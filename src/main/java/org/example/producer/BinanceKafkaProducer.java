package org.example.producer;

import org.apache.kafka.clients.producer.*;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.net.URI;
import java.util.Properties;

public class BinanceKafkaProducer {

    public static void main(String[] args) throws Exception {

        // 🔧 Kafka config
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:29092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.ACKS_CONFIG, "1");

        KafkaProducer<String, String> producer =
                new KafkaProducer<>(props);

        // 🌍 Binance WebSocket
        URI uri = new URI("wss://stream.binance.com:9443/ws/btcusdt@trade");

        WebSocketClient wsClient = new WebSocketClient(uri) {

            @Override
            public void onOpen(ServerHandshake handshake) {
                System.out.println("✅ Connected to Binance");
            }

            @Override
            public void onMessage(String message) {
                try {
                    String symbol =
                            message.split("\"s\":\"")[1].split("\"")[0];
                    String price =
                            message.split("\"p\":\"")[1].split("\"")[0];

                    String value = "BINANCE:" + symbol + "," + price;

                    producer.send(
                            new ProducerRecord<>("crypto-prices", symbol, value)
                    );

                    System.out.println("➡ Sent: " + value);

                } catch (Exception e) {
                    System.err.println("❌ Parse error: " + e.getMessage());
                }
            }

            @Override
            public void onClose(int code, String reason, boolean remote) {
                System.out.println("WebSocket closed: " + reason);
            }

            @Override
            public void onError(Exception ex) {
                ex.printStackTrace();
            }
        };

        wsClient.connect();

        // 🛑 keep JVM alive
        Thread.currentThread().join();
    }
}
