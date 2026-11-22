package com.alok.MiniKafka.assignor;

import com.alok.MiniKafka.model.Partition;

import java.util.ArrayList;
import java.util.List;

public class PartitionAssignor {

    public List<Partition> assignPartitions(
            List<Partition> partitions,
            int consumerIndex,
            int totalConsumers) {

        List<Partition> assignedPartitions = new ArrayList<>();

        for (int i = 0; i < partitions.size(); i++) {

            if (i % totalConsumers == consumerIndex) {
                assignedPartitions.add(partitions.get(i));
            }
        }

        return assignedPartitions;
    }
}

