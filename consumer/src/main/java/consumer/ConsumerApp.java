package consumer;

import com.rabbitmq.client.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

public class ConsumerApp {

    private static final String[] COLAS = {
            "BANRURAL",
            "BI",
            "GYT"
    };

    public static void main(String[] args) throws Exception {

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        factory.setUsername("Kmedrano");
        factory.setPassword("Ktenytor4");

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        ObjectMapper mapper = new ObjectMapper();
        HttpClient client = HttpClient.newHttpClient();

        for (String cola : COLAS) {

            channel.queueDeclare(cola, true, false, false, null);

            System.out.println("Escuchando cola " + cola);

            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
           
                try {

                    String json = new String(delivery.getBody());

                    System.out.println("Mensaje recibido: " + json);

                    JsonNode node = mapper.readTree(json);
                    ObjectNode obj = (ObjectNode) node;
                    
                    
                    double monto = node.get("monto").asDouble();

                    System.out.println("Monto recibido: " + monto);

                    if (monto > 4000) {

                        System.out.println("Transacción rechazada por monto mayor a 4000");

                        

                        channel.basicAck(
                                delivery.getEnvelope().getDeliveryTag(),
                                false
                        );

                        return;
                    }

                    obj.put("nombre", "Kevin Medrano");
                    obj.put("carnet", "0905-23-8229");
                    
                    

                    String jsonModificado = mapper.writeValueAsString(obj);

                    String url = "https://7e0d9ogwzd.execute-api.us-east-1.amazonaws.com/default/guardarTransacciones";

                    boolean enviado = false;

                    for (int intento = 1; intento <= 2; intento++) {

                        try {

                            HttpRequest request = HttpRequest.newBuilder()
                                    .uri(URI.create(url))
                                    .header("Content-Type", "application/json")
                                    .POST(HttpRequest.BodyPublishers.ofString(jsonModificado))
                                    .build();

                            HttpResponse<String> response =
                                    client.send(request, HttpResponse.BodyHandlers.ofString());

                            System.out.println("Respuesta API: " + response.body());

                            if (response.statusCode() == 200 || response.statusCode() == 201) {

                                enviado = true;

                                channel.basicAck(
                                        delivery.getEnvelope().getDeliveryTag(),
                                        false
                                );

                                System.out.println("Mensaje confirmado (ACK)");

                                break;

                            }

                        } catch (Exception e) {

                            System.out.println("Intento " + intento + " falló");

                        }

                    }

                    if (!enviado) {

                        System.out.println("No se pudo enviar la transacción");

                    }

                } catch (Exception e) {

                    System.out.println("Error procesando mensaje");
                    e.printStackTrace();

                }

            };

            channel.basicConsume(cola, false, deliverCallback, consumerTag -> {});
        }

    }
    
    
}