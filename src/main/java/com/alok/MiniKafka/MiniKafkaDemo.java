
package com.alok.MiniKafka;

import com.alok.MiniKafka.broker.Broker;
import com.alok.MiniKafka.consumer.Consumer;
import com.alok.MiniKafka.group.ConsumerGroup;
import com.alok.MiniKafka.producer.Producer;

public class MiniKafkaDemo {

    public static void main(String[] args) {

        // Create Broker
        Broker broker = new Broker();

        // Create topic with 2 partitions
        broker.createTopic("orders", 2);

        // Create Producer
        Producer producer = new Producer(broker);

        // Send 6 messages
        producer.send("orders", "Order #101 created");
        producer.send("orders", "Order #102 created");
        producer.send("orders", "Order #103 created");
        producer.send("orders", "Order #104 created");
        producer.send("orders", "Order #105 created");
        producer.send("orders", "Order #106 created");

        // Create Consumer Groups
        ConsumerGroup emailGroup =
                new ConsumerGroup("email-service");

        ConsumerGroup notificationGroup =
                new ConsumerGroup("notification-service");

        // Create two consumers in the same group
        Consumer emailConsumer1 =
                new Consumer(broker, emailGroup, 0, 2);

        Consumer emailConsumer2 =
                new Consumer(broker, emailGroup, 1, 2);

        // Create one consumer in a different group
        Consumer notificationConsumer =
                new Consumer(broker, notificationGroup, 0, 1);

        // Email Consumer 1
        System.out.println("\n--- Email Consumer 1 ---");
        emailConsumer1.consume("orders");

        // Email Consumer 2
        System.out.println("\n--- Email Consumer 2 ---");
        emailConsumer2.consume("orders");

        // Notification Consumer
        System.out.println("\n--- Notification Consumer ---");
        notificationConsumer.consume("orders");
    }
}
