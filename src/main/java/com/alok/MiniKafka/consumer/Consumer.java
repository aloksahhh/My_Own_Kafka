
package com.alok.MiniKafka.consumer;

import com.alok.MiniKafka.assignor.PartitionAssignor;
import com.alok.MiniKafka.broker.Broker;
import com.alok.MiniKafka.group.ConsumerGroup;
import com.alok.MiniKafka.model.Message;
import com.alok.MiniKafka.model.Partition;
import com.alok.MiniKafka.model.Topic;

import java.util.List;

public class Consumer {

    private Broker broker;
    private ConsumerGroup consumerGroup;
    private PartitionAssignor partitionAssignor;
    private int consumerIndex;
    private int totalConsumers;

    public Consumer(Broker broker,
                    ConsumerGroup consumerGroup,
                    int consumerIndex, int totalConsumers) {
        this.broker = broker;
        this.consumerGroup = consumerGroup;
        this.partitionAssignor=new PartitionAssignor();

        this.consumerIndex=consumerIndex;
        this.totalConsumers=totalConsumers;
    }

    public void consume(String topicName) {

        Topic topic = broker.getTopic(topicName);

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

                currentOffset++;
            }

            consumerGroup.updateOffset(topicName, partitionId, currentOffset);
        }
    }
}
