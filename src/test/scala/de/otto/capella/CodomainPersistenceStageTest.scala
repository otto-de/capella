package de.otto.capella

import com.fasterxml.jackson.databind.JsonNode
import de.otto.capella.CodomainPersistenceStage.persistCodomainMessages
import de.otto.capella.JsonSupport.mapper
import de.otto.capella.Message
import de.otto.capella.MessageId
import de.otto.capella.TestUtils.*
import de.otto.capella.statestore.StateStoreSection
import org.scalatest.diagrams.Diagrams
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import ox.flow.Flow

class CodomainPersistenceStageTest extends AnyFlatSpec, Matchers, Diagrams:

    "CodomainPersistenceStage" should "persist an outgoing Codomain Aggregate" in:

        // given
        val stateStore = InMemoryStateStore()

        val categoryId = MessageId("327")
        val authorId = MessageId("f3d2b210-7391-40c1-92bd-370caddd59b6")
        val bookId = MessageId("f998258d-5081-4b20-b41d-865134b80eb2")
        val book =
            Message(mapper.readTree(s"""
                {   
                    "id": "$bookId",
                    "categoryId": "$categoryId",
                    "authorId": "$authorId",
                    "title": "The Lord of the Rings",
                    "isbn13": "9783608960358",
                    "price": { "amount": 90, "currency": "Euro"}
                }
            """))
        val pass = mockedKafkaRecord(bookId.toString, book.toJson)

        // when
        val src = Flow.fromValues(
            (Seq((bookId, Some(book))), Seq(pass))
        )
        val out = src.persistCodomainMessages(stateStore).runToList()

        // then
        assert(stateStore.getJson(s"${StateStoreSection.COD}/$bookId") == Some(book.toJson))
        assert(out.size == 1)
        assert(out(0)._1 == Seq((bookId, Some(book))))
        assert(out(0)._2 == Seq(pass))

    it should "persist multiple outgoing Codomain Aggregates" in:

        // given
        val stateStore = InMemoryStateStore()

        val categoryId = MessageId("327")
        val authorId = MessageId("f3d2b210-7391-40c1-92bd-370caddd59b6")

        val bookId1 = MessageId("f998258d-5081-4b20-b41d-865134b80eb2")
        val book1 =
            Message(mapper.readTree(s"""
                {   
                    "id": "$bookId1",
                    "categoryId": "$categoryId",
                    "authorId": "$authorId",
                    "title": "The Silmarillion",
                    "isbn13": "9780008537890",
                    "price": { "amount": 56, "currency": "Euro"}
                }
            """))
        val bookPass1 = mockedKafkaRecord(bookId1.toString, book1.toJson)

        val bookId2 = MessageId("31a94690-f53d-421f-8428-a14a06a8081b")
        val book2 =
            Message(mapper.readTree(s"""
                {   
                    "id": "$bookId2",
                    "categoryId": "$categoryId",
                    "authorId": "$authorId",
                    "title": "The Hobbit",
                    "isbn13": "9780261103283",
                    "price": { "amount": 27.50, "currency": "Euro"}
                }
            """))
        val bookPass2 = mockedKafkaRecord(bookId2.toString, book2.toJson)

        val bookId3 = MessageId("8103cf50-e5fd-45b3-9df8-f2554ef011ad")
        val book3 =
            Message(mapper.readTree(s"""
                {   
                    "id": "$bookId3",
                    "categoryId": "$categoryId",
                    "authorId": "$authorId",
                    "title": "The Lord of the Rings",
                    "isbn13": "9783608960358",
                    "price": { "amount": 90, "currency": "Euro"}
                }
            """))
        val bookPass3 = mockedKafkaRecord(bookId3.toString, book3.toJson)

        // when
        val src = Flow.fromValues(
            (
                Seq((bookId1, Some(book1)), (bookId2, Some(book2)), (bookId3, Some(book3))),
                Seq(bookPass1, bookPass2, bookPass3)
            )
        )
        val out = src.persistCodomainMessages(stateStore).runToList()

        // then
        assert(stateStore.getJson(s"${StateStoreSection.COD}/$bookId1") == Some(book1.toJson))
        assert(stateStore.getJson(s"${StateStoreSection.COD}/$bookId2") == Some(book2.toJson))
        assert(stateStore.getJson(s"${StateStoreSection.COD}/$bookId3") == Some(book3.toJson))
        assert(out.size == 1)
        assert(out(0)._1 == Seq((bookId1, Some(book1)), (bookId2, Some(book2)), (bookId3, Some(book3))))
        assert(out(0)._2 == Seq(bookPass1, bookPass2, bookPass3))

    it should "delete Codomain Aggregate when deletion arrives" in:

        // given
        val stateStore = InMemoryStateStore()

        val categoryId = MessageId("327")
        val authorId = MessageId("f3d2b210-7391-40c1-92bd-370caddd59b6")

        val bookId = MessageId("f998258d-5081-4b20-b41d-865134b80eb2")
        val book =
            Message(mapper.readTree(s"""
                {   
                    "id": "$bookId",
                    "categoryId": "$categoryId",
                    "authorId": "$authorId",
                    "title": "The Lord of the Rings",
                    "isbn13": "9783608960358",
                    "price": { "amount": 90, "currency": "Euro"}
                }
            """))
        val pass = mockedKafkaRecord(bookId.toString, book.toJson)

        // when (1)
        val src = Flow.fromValues(
            (Seq((bookId, Some(book))), Seq(pass))
        )
        src.persistCodomainMessages(stateStore).runDrain()

        // then (1)
        assert(stateStore.getJson(s"${StateStoreSection.COD}/$bookId") == Some(book.toJson))

        // when (2)
        val src2 = Flow.fromValues(
            (Seq((bookId, None)), Seq(pass))
        )
        val out = src2.persistCodomainMessages(stateStore).runToList()

        // then (2)
        assert(stateStore.getJson(s"${StateStoreSection.COD}/$bookId") == None)
        assert(out(0)._1 == Seq((bookId, None)))
        assert(out(0)._2 == Seq(pass))

    it should "skip equal JSON per id but retain the input offsets, including for empty output" in:
        val store = InMemoryStateStore()
        val a = MessageId("a")
        val b = MessageId("b")
        val value = Message(mapper.readTree("""{"count":2,"ids":[1,2]}"""))
        val reordered = Message(mapper.readTree("""{"ids":[1,2],"count":2}"""))
        val changed = Message(mapper.readTree("""{"count":2,"ids":[2,1]}"""))
        val batches = Seq(
            Seq((a, Some(value)), (b, Some(value))),
            Seq((a, Some(reordered))),
            Seq((b, Some(value)), (a, Some(changed)), (a, Some(changed))),
            Seq((a, Some(value)))
        )
        val input = batches.zipWithIndex.map: (batch, i) =>
            (batch, Seq(mockedKafkaRecord("input", value.toJson, offset = i.toLong)))
        val out = Flow.fromIterable(input).persistCodomainMessages(store).runToList()
        out.map(_._1) shouldEqual Seq(batches.head, Seq.empty, Seq((a, Some(changed))), batches.last)
        out.map(_._2) shouldEqual input.map(_._2)
        store.getJson(s"${StateStoreSection.COD}/$a") shouldEqual Some(value.toJson)

    it should "forward tombstones and allow an identical value after deletion" in:
        val id = MessageId("a")
        val value = Message(mapper.readTree("""{"count":1}"""))
        val pass = mockedKafkaRecord("a", value.toJson)
        val changes = Seq(Some(value), None, None, Some(value))
        val input = changes.map(v => (Seq((id, v)), Seq(pass)))
        Flow.fromIterable(input).persistCodomainMessages(InMemoryStateStore()).runToList() shouldEqual input

    it should "emit the first value after a restart even if an earlier run stored it before delivery" in:
        val store = InMemoryStateStore()
        val id = MessageId("a")
        val value = Message(mapper.readTree("""{"count":1}"""))
        val batch = (Seq((id, Some(value))), Seq(mockedKafkaRecord("a", value.toJson)))
        val flow = Flow.fromValues(batch).persistCodomainMessages(store)
        flow.runDrain()
        flow.runToList() shouldEqual List(batch)
        Flow.fromValues(batch).persistCodomainMessages(store).runToList() shouldEqual List(batch)

    it should "forward equal values when filtering is disabled" in:
        val value = Message(mapper.readTree("""{"count":1}"""))
        val batch = (Seq((MessageId("a"), Some(value))), Seq(mockedKafkaRecord("a", value.toJson)))
        val out = Flow.fromValues(batch, batch)
            .persistCodomainMessages(InMemoryStateStore(), filterUnchanged = false)
            .runToList()
        out shouldEqual List(batch, batch)

    it should "filter repeats across large groups without dropping later changes" in:
        val store = InMemoryStateStore()
        val first = Message(mapper.readTree("""{"v":1}"""))
        val last = Message(mapper.readTree("""{"v":2}"""))
        val values = Vector.tabulate(300)(n => (MessageId(n.toString), Some(first)))
        val update = (MessageId("0"), Some(last))
        val batch = (values ++ values :+ update, Seq(mockedKafkaRecord("0", last.toJson)))
        val out = Flow.fromValues(batch).persistCodomainMessages(store).runToList()
        out.head._1 shouldEqual (values :+ update)
        store.getJson(s"${StateStoreSection.COD}/0") shouldEqual Some(last.toJson)
