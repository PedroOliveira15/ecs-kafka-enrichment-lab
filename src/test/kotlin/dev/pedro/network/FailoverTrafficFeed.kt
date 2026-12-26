package dev.pedro.network

import dev.pedro.network.FailoverTraffic.Delivery
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import java.time.Duration
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReferenceArray

/** The scheduler never waits for an ACK, group assignment, SQL, or an inbox effect. */
internal class FailoverTrafficFeed : AutoCloseable {
    private val topic = "network.readings.v1"
    private val producer = KafkaProducer(
        mapOf(
            "bootstrap.servers" to "kafka:9092", "acks" to "all", "enable.idempotence" to true,
            "request.timeout.ms" to 5000, "delivery.timeout.ms" to 15000, "max.block.ms" to 5000,
            "buffer.memory" to 1_048_576L
        ), StringSerializer(), StringSerializer()
    )
    private val sender = ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, ArrayBlockingQueue(32),
        Thread.ofPlatform().daemon().name("traffic-sender").factory())
    private val plan = FailoverTraffic.plan
    private val records = plan.map { ProducerRecord(topic, it.input.partition, it.input.id, it.input.body) }

    fun prepare() {
        check(producer.partitionsFor(topic).size == 4)
        sender.prestartCoreThread()
    }

    fun run(clock: FailoverTrafficClock): List<Delivery> {
        val replies = AtomicReferenceArray<Delivery?>(plan.size)
        val done = CountDownLatch(plan.size)
        plan.forEachIndexed { index, offer ->
            clock.waitUntil(offer.dueUs)
            try {
                sender.execute {
                    val record = records[index]
                    val sent = clock.us()
                    try {
                        producer.send(record) { ack, error ->
                            val at = clock.us()
                            if (error == null && ack.partition() == offer.input.partition) {
                                replies[index] = Delivery(offer, ack.offset(), sent, at)
                            }
                            done.countDown()
                        }
                    } catch (_: RuntimeException) {
                        done.countDown()
                    }
                }
            } catch (_: RejectedExecutionException) {
                // Account for a full queue. Never postpone the next tick to wait for room.
                done.countDown()
            }
        }
        clock.waitUntil(FailoverTraffic.ticks * FailoverTraffic.tickUs)
        val complete = done.await(20, TimeUnit.SECONDS)
        val deliveries = plan.indices.mapNotNull { replies[it] }
        val missed = plan.size - deliveries.size
        val maxSlip = deliveries.maxOfOrNull { it.sendUs - it.offer.dueUs } ?: 0L
        if (!complete || missed > 0 || maxSlip > 2_000_000L) {
            println("CONTINUOUS_FAILURE stage=producer missed=$missed maxSlipUs=$maxSlip")
            error("Incomplete schedule")
        }
        FailoverTraffic.verify(deliveries)
        return deliveries
    }

    override fun close() {
        sender.shutdownNow()
        try {
            check(sender.awaitTermination(6, TimeUnit.SECONDS))
        } finally {
            producer.close(Duration.ofSeconds(5))
        }
    }
}
