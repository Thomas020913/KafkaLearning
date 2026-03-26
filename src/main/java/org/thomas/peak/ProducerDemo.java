package org.thomas.peak;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import java.util.Properties;

// 生产者：模拟高并发洪峰（削峰测试）
public class ProducerDemo {
    private static final String BROKER = "localhost:9092";
    private static final String TOPIC = "peak_topic"; // 削峰主题

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKER);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        // 重点：瞬间发 1000 条消息（高并发洪峰）
        System.out.println("开始发送洪峰流量 1000 条...");
        for (int i = 1; i <= 1000; i++) {
            String msg = "削峰消息 => 编号:" + i;
            producer.send(new ProducerRecord<>(TOPIC, msg));
        }
        System.out.println("1000 条洪峰消息已全部发给 Kafka！");

        producer.flush();
        producer.close();
    }
}