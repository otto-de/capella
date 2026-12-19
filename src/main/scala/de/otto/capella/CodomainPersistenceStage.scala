package de.otto.capella

import de.otto.capella.JsonSupport.mapper
import de.otto.capella.SimpleProcessingTimeLogger.measureMap
import de.otto.capella.kafka.Passthrough
import de.otto.capella.statestore.StateStore
import de.otto.capella.statestore.StateStore.BatchOperation
import de.otto.capella.statestore.StateStoreSection
import ox.flow.Flow

import java.nio.ByteBuffer
import java.util.UUID
import scala.collection.mutable

object CodomainPersistenceStage:
    private type Update = (MessageId, Option[Message])
    private def key(id: MessageId): String = s"${StateStoreSection.COD}/$id"
    private def marker(id: MessageId): String = s"${StateStoreSection.COD_RUN}/$id"

    extension (in: Flow[(Seq[(MessageId, Option[Message])], Seq[Passthrough])])

        /** Compare final JSON per ID. Preserve the input offsets even when the entire output is filtered. */
        def persistCodomainMessages(
            stateStore: StateStore,
            filterUnchanged: Boolean = true
        ): Flow[(Seq[(MessageId, Option[Message])], Seq[Passthrough])] =
            Flow.usingEmit: emit =>
                // Persistence precedes Kafka delivery. A previous run's value is not proof of publication.
                val runId = Option.when(filterUnchanged):
                    val run = UUID.randomUUID()
                    ByteBuffer.allocate(16)
                        .putLong(run.getMostSignificantBits)
                        .putLong(run.getLeastSignificantBits)
                        .array()
                in.map:
                    measureMap("CodomainPersistence"): (payloads, passthroughs) =>
                        // Bound temporary state even when a single update affects many aggregates.
                        val output = payloads.grouped(128).flatMap(group => persistGroup(group, stateStore, runId))
                        (output.toVector, passthroughs)
                .runForeach(batch => emit(batch))

    private def persistGroup(group: Seq[Update], store: StateStore, runId: Option[Array[Byte]]): Seq[Update] =
        val previous = mutable.Map.empty[MessageId, Message]
        runId.foreach: run =>
            val ids = group.collect { case (id, Some(_)) => id }.distinct
            val markers = store.getBatch(ids.map(marker))
            val seen = ids.zip(markers).collect { case (id, Some(bytes)) if bytes.sameElements(run) => id }
            val values = store.getBatch(seen.map(key))
            seen.zip(values).foreach: (id, value) =>
                value.foreach(bytes => previous.update(id, Message(mapper.readTree(bytes))))

        val writes = Vector.newBuilder[BatchOperation]
        val output = group.iterator.filter:
            case (id, None) =>
                previous.remove(id)
                writes += BatchOperation.Delete(key(id))
                writes += BatchOperation.Delete(marker(id))
                true
            case (id, Some(message)) if previous.get(id).contains(message) => false
            case (id, Some(message)) =>
                writes += BatchOperation.Put(key(id), mapper.writeValueAsBytes(message.toJson))
                runId.foreach: run =>
                    if !previous.contains(id) then writes += BatchOperation.Put(marker(id), run)
                    previous.update(id, message)
                true
        .toVector
        store.writeBatch(writes.result())
        output
