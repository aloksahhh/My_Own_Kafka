package com.alok.MiniKafka;

import com.alok.MiniKafka.broker.Broker;
import com.alok.MiniKafka.consumer.Consumer;
import com.alok.MiniKafka.group.ConsumerGroup;
import com.alok.MiniKafka.producer.Producer;

public class MiniKafkaDemo {

    public static void main(String[] args) {

        Broker broker = new Broker();

        broker.createTopic("orders", 1);

        Producer producer = new Producer(broker);

        producer.send("orders", "Order #101 created");
        producer.send("orders", "Order #102 created");
        producer.send("orders", "Order #103 created");

        ConsumerGroup emailGroup =
                new ConsumerGroup("email-service");

        Consumer consumer =
                new Consumer(broker, emailGroup);

        // Simulate failure before the first acknowledgment
        consumer.simulateNextFailure();

        System.out.println("\n--- First Consumption Attempt ---");

        try {
            consumer.consume("orders");
        } catch (RuntimeException exception) {
            System.out.println("Failure caught: " + exception.getMessage());
        }

        System.out.println("\n--- Second Consumption Attempt ---");

        consumer.consume("orders");
    }
}