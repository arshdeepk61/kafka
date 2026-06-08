package org.example.model;

/**
 * The "message" we send through Kafka. A plain Java record.
 *
 * Spring serializes this to JSON on the way out (producer) and back to an
 * object on the way in (consumer) — see the (de)serializer settings in
 * application.yml. Kafka itself only ever stores bytes; JSON is just the
 * agreed-upon shape of those bytes.
 *
 * @param orderId  used as the Kafka KEY — all events for the same order land
 *                 on the same partition, so they stay in order. (See README §5.)
 * @param item     what was ordered
 * @param quantity how many
 */
public record OrderEvent(String orderId, String item, int quantity) {
}
