
package com.alok.MiniKafka.consumer;

import com.alok.MiniKafka.assignor.PartitionAssignor;
import com.alok.MiniKafka.broker.Broker;
import com.alok.MiniKafka.group.ConsumerGroup;
import com.alok.MiniKafka.model.Message;
import com.alok.MiniKafka.model.Partition;
import com.alok.MiniKafka.model.Topic;

import java.util.List;
import java.util.UUID;


public class Consumer {

    private Broker broker;
    private ConsumerGroup consumerGroup;
    private PartitionAssignor partitionAssignor;
    private String consumerId;

    private boolean simulateFailer=false;

    public Consumer(Broker broker,
                    ConsumerGroup consumerGroup
                    ) {
        this.broker = broker;
        this.consumerGroup = consumerGroup;
        this.partitionAssignor=new PartitionAssignor();
        this.consumerId = UUID.randomUUID().toString();


        this.consumerGroup.addConsumer(consumerId);

    }

    public void consume(String topicName) {

        Topic topic = broker.getTopic(topicName);

        int consumerIndex = consumerGroup.getConsumerIndex(consumerId);
        int totalConsumers= consumerGroup.getTotalConsumers();

        if (topic == null) {
            System.out.println("Topic not found: " + topicName);
            return;
        }
        List<Partition> assignedPartitions =
                partitionAssignor.assignPartitions(
                        topic.getPartitions(),
                        consumerIndex,
                        totalConsumers
                );
        System.out.println("Consumer "+consumerId+
                " assigned Partitions: "+
                assignedPartitions.stream()
                        .map(Partition::getPartitionId)
                        .toList());

        for(Partition partition : assignedPartitions) {

            int partitionId = partition.getPartitionId();
            int currentOffset = consumerGroup.getOffset(topicName,partitionId);

            while (currentOffset < partition.getMessages().size()) {

                Message message = partition.getMessages().get(currentOffset);

                System.out.println(
                        consumerGroup.getGroupId()
                                + " consumed from partition "
                                +partitionId
                                +":"
                                + message.getContent()
                );

                if(simulateFailer){
                    simulateFailer=false;

                    System.out.println("consumer crashed before acknowledging the message");

                    throw new  RuntimeException("Simulated consumer failer");
                }

                acknowledgeMessage(topicName, partitionId, currentOffset);

                currentOffset++;
            }
        }
    }

    private void acknowledgeMessage(String topicName,int partitionId, int messageOffset){

        consumerGroup.updateOffset(topicName,partitionId,messageOffset +1);

        System.out.println("Message acknowledge.Partition: "
        +partitionId
        +", committed offset: "
        +(messageOffset+1));
    }

    public void simulateNextFailure(){
        this.simulateFailer=true;
    }

    public void close(){
        consumerGroup.removeConsumer(consumerId);
        System.out.println("Consumer left group: "+consumerId);
    }
}
