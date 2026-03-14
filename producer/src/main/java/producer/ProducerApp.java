package producer;

import com.rabbitmq.client.*;
import com.fasterxml.jackson.databind.*;

import java.net.URI;
import java.net.http.*;

public class ProducerApp {

    public static void main(String[] args) throws Exception {

      
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        factory.setUsername("Kmedrano");
        factory.setPassword("Ktenytor4");
        factory.setPort(5672);

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

     
        String url = "https://hly784ig9d.execute-api.us-east-1.amazonaws.com/default/transacciones";

        HttpClient client = HttpClient.newHttpClient();

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .GET()
                .build();

        HttpResponse<String> response =
                client.send(request, HttpResponse.BodyHandlers.ofString());

        String json = response.body();

        System.out.println("JSON recibido");

        ObjectMapper mapper = new ObjectMapper();

        JsonNode root = mapper.readTree(json);

        JsonNode transacciones = root.get("transacciones");

        for (JsonNode t : transacciones) {

            String banco = t.get("bancoDestino").asText();
            if(!banco.equals("BANRURAL") &&
            		   !banco.equals("BI") &&
            		   !banco.equals("GYT")) {
            		    continue;
            		}
            
            channel.queueDeclare(banco, true, false, false, null);

         
            String mensaje = mapper.writeValueAsString(t);

            channel.basicPublish("", banco, null, mensaje.getBytes());

            System.out.println("Transacción enviada a cola: " + banco);
        }

        channel.close();
        connection.close();
    }
}