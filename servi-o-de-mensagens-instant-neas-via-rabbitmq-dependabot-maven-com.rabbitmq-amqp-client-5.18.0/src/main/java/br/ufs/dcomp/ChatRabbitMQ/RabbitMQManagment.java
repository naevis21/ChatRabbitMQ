package br.ufs.dcomp.ChatRabbitMQ;

import org.json.JSONArray;
import org.json.JSONObject;
import com.google.protobuf.ByteString;
import com.rabbitmq.client.Channel;
import java.io.IOException;
import com.rabbitmq.client.*;
import com.rabbitmq.client.AMQP.Queue.DeclareOk;
import java.util.Scanner;
import java.util.concurrent.TimeoutException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.io.UnsupportedEncodingException;
import java.util.Arrays;
import java.util.List;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.Base64;
import java.util.ArrayList;


public class RabbitMQManagment {
  private ConnectionFactory factory;
  private Connection connection;
  public Channel channel;
  private final String DEFAULT_PROMPT = ">> ";
  
  public RabbitMQManagment() {
    this.setupConnectionRabbitMQ();
  }
  
  public List<String> getExchangeBindings(String exchangeName) {
    HttpURLConnection connection = null;
    String bindings = "";
    List<String> destinations = new ArrayList<>();
    try {
      URL url = new URL("http://localhost:15672/api/exchanges/%2F/"+ exchangeName + "/bindings/source");
      connection = (HttpURLConnection) url.openConnection();
      connection.setRequestMethod("GET");
      connection.setRequestProperty("Content-Type", "application/x-www-form-urlencoded");

      connection.setRequestProperty("Content-Language", "en-US");
      String userpass = "admin:password";
      String basicAuth = "Basic " + new String(Base64.getEncoder().encode(userpass.getBytes()));
      connection.setRequestProperty ("Authorization", basicAuth);

      connection.setUseCaches(false);
      connection.setDoOutput(true);

      InputStream is = connection.getInputStream();
      BufferedReader rd = new BufferedReader(new InputStreamReader(is));
      StringBuilder response = new StringBuilder();
      String line;
      while ((line = rd.readLine()) != null) {
        response.append(line);
        response.append('\r');
      }
      
      rd.close();

      bindings = response.toString();
      JSONArray jsonArray = new JSONArray(bindings);

      for (int i = 0; i < jsonArray.length(); i++) {
        JSONObject jsonObject = jsonArray.getJSONObject(i);
        String destination = jsonObject.getString("destination");
        destinations.add(destination);
      }
      
      } catch (Exception e) {
        e.printStackTrace();
      } finally {
        if (connection != null) connection.disconnect();
      }

    return destinations;
  }
    
  public List<String> getExchanges() {
    HttpURLConnection connection = null;
    String exchanges = "";
    List<String> listExchanges = new ArrayList<>();
    try {
      URL url = new URL("http://localhost:15672/api/exchanges");
      connection = (HttpURLConnection) url.openConnection();
      connection.setRequestMethod("GET");
      connection.setRequestProperty("Content-Type", "application/x-www-form-urlencoded");

      connection.setRequestProperty("Content-Language", "en-US");
      String userpass = "admin:password";
      String basicAuth = "Basic " + new String(Base64.getEncoder().encode(userpass.getBytes()));
      connection.setRequestProperty ("Authorization", basicAuth);

      connection.setUseCaches(false);
      connection.setDoOutput(true);

      InputStream is = connection.getInputStream();
      BufferedReader rd = new BufferedReader(new InputStreamReader(is));
      StringBuilder response = new StringBuilder();
      String line;
      while ((line = rd.readLine()) != null) {
        response.append(line);
        response.append('\r');
      }
      
      rd.close();

      exchanges = response.toString();
      JSONArray jsonArray = new JSONArray(exchanges);

      for (int i = 0; i < jsonArray.length(); i++) {
        JSONObject jsonObject = jsonArray.getJSONObject(i);
        String exchange = jsonObject.getString("name");
        if (exchange.isEmpty() || exchange.startsWith("amq.")) continue;
        listExchanges.add(exchange);
      }
      
      } catch (Exception e) {
        e.printStackTrace();
      } finally {
        if (connection != null) connection.disconnect();
      }

    return listExchanges;
  }
  
  public void sendMessage(String message, String recipientUsername, String username) throws IOException {
    ProtoMessage.Message protoMessage = ProtoMessage.Message.newBuilder()
      .setSender(username)
      .setDate(ChatUtils.getCurrentDate()) 
      .setTime(ChatUtils.getCurrentTime())
      .setGroup("")
      .setContent(ProtoMessage.Content.newBuilder()
        .setMimeType("text/plain")
        .setBody(ByteString.copyFrom(message.getBytes("UTF-8")))
        .setName("")
        .build())
      .build();

    byte[] serializedMessage = protoMessage.toByteArray();
    
    try {
      channel.basicPublish("", recipientUsername, null, serializedMessage);
    } catch (IOException e) {
      System.err.println("Erro ao tentar enviar mensagem para " + recipientUsername + ": " + e.getMessage());
    }
  }
  
  public void setupConnectionRabbitMQ() {
    try {
      factory = new ConnectionFactory();
      factory.setHost("localhost");
      factory.setUsername("admin");
      factory.setPassword("password");
      factory.setVirtualHost("/");
      connection = factory.newConnection();
      channel = connection.createChannel(); 
    } catch (IOException | TimeoutException e) {
      System.err.println("Erro ao tentar connectar com o RabbitMQ: " + e.getMessage());
    }
  }
  
  public void closeConnectionRabbitMQ() throws IOException {
    try {
      channel.close();
      connection.close();
    } catch (IOException | TimeoutException e) {
      System.err.println("Erro ao tentar fechar a conexão com o RabbitMQ: " + e.getMessage());
    }
  }
  
  public void createUserQueue(String username) throws IOException {
     try {
      channel.queueDeclare(username, true, false, false, null);
      channel.queueDeclare(username + "_file", true, false, false, null);
    } catch (IOException e) {
      System.err.println("Erro ao criar a fila do usuário: " + e.getMessage());
    }
  }
  
  public boolean verifyExchangeExists(String groupName) {
    // https://www.rabbitmq.com/client-libraries/java-api-guide#passive-declaration
    boolean exchangeExists = false;
    
    try {
      Channel temporaryChannel = connection.createChannel();
      try {
        temporaryChannel.exchangeDeclarePassive(groupName);
        exchangeExists = true;
      } catch (IOException e) {
        exchangeExists = false;
      }
      
      
      if (exchangeExists) {
        try {
          temporaryChannel.close();
        } catch (IOException | TimeoutException e) {
          System.err.println("Erro ao fechar o canal temporário: " + e.getMessage());
        }
      }
    } catch (IOException e) {
      System.err.println("Erro ao criar o canal temporário: " + e.getMessage());
    }
  
    
    return exchangeExists;
  }
  
  public void createExchange(String groupName) {
    try {
      channel.exchangeDeclare(groupName, "fanout");
      System.out.println("Grupo '" + groupName + "' criado com sucesso!");
    } catch (IOException e) {
      System.err.println("Erro ao criar grupo de usuários: " + e.getMessage());
    }
  }
  
  public void removeExchange(String groupName) {
    try {
      channel.exchangeDelete(groupName, false);
      System.out.println("Grupo '" + groupName + "' removido com sucesso!");
    } catch (IOException e) {
      System.err.println("Erro ao remover grupo de usuários: " + e.getMessage());
    }
  }
  
  public void addUserQueueToExchangeGroup(String userToAdd, String groupName, String username) {
    try {
      channel.queueBind(userToAdd, groupName, "");
      if (userToAdd.equals(username)) {
        System.out.println("Você foi adicionado ao grupo '" + groupName + "'!");
      } else {
        System.out.println(userToAdd + " foi adicionado ao grupo '" + groupName + "'!");
      }
      
    } catch (IOException e) {
      System.err.println("Erro ao adicionar usuário ao grupo " + groupName + ": " + e.getMessage());
    }
  }
  
  public void sendMessageToExchangeGroup(String groupName, String message, String username) {
    try {
      ProtoMessage.Message protoMessage = ProtoMessage.Message.newBuilder()
        .setSender(username)
        .setDate(ChatUtils.getCurrentDate()) 
        .setTime(ChatUtils.getCurrentTime())
        .setGroup(groupName)
        .setContent(ProtoMessage.Content.newBuilder()
          .setMimeType("text/plain")
          .setBody(ByteString.copyFrom(message.getBytes("UTF-8")))
          .setName("")
          .build())
        .build();
  
      byte[] serializedMessage = protoMessage.toByteArray();
      channel.basicPublish(groupName, "", null, serializedMessage);
    } catch(IOException e) {
      System.err.println("Erro ao enviar mensagem ao grupo '" + groupName + "': " + e.getMessage());
    }
  }
  
  public void removeUserQueueToExchangeGroup(String userToAdd, String groupName, String username) {
    try {
      channel.queueUnbind(userToAdd, groupName, "");
      if (userToAdd.equals(username)) {
        System.out.println("Você foi removido do grupo '" + groupName + "'!");
      } else {
        System.out.println(userToAdd + " foi removido ao grupo '" + groupName + "'!");
      }
      
    } catch (IOException e) {
      System.err.println("Erro ao remover usuário ao grupo " + groupName + ": " + e.getMessage());
    }
  }
  
  public boolean verifyUserQueueExists(String username) {
    return verifyUserQueueExists(username, true);
  }
  
  public boolean verifyUserQueueExists(String username, boolean printUserAlreadyExistsMessage) {
    // https://www.rabbitmq.com/client-libraries/java-api-guide#passive-declaration
    boolean queueExists = false;
    try {
      Channel temporaryChannel = connection.createChannel();
      
      try {
        temporaryChannel.queueDeclarePassive(username);
        queueExists = true;
      } catch (IOException e) {
        queueExists = false;
      }
      
      if (queueExists) {
        try {
          temporaryChannel.close();
        } catch (IOException | TimeoutException e) {
          System.err.println("Erro ao fechar o canal temporário: " + e.getMessage());
        }
      }
      
     } catch (IOException e) {
      System.err.println("Erro ao criar o canal temporário: " + e.getMessage());
    }
    
    if (!queueExists && printUserAlreadyExistsMessage) System.out.println("Esse username não está cadastrado. Por favor, tente um diferente.");
    
    return queueExists;
  }
  
  public boolean verifyUserQueueBindingExchangeGroup(String userQueue, String groupName) {
    return getExchangeBindings(groupName).contains(userQueue);
  }
  
  public void sendFile(byte[] fileContent, String fileName, String recipientUsername, String senderUsername) throws Exception {
        ProtoMessage.Message message = ProtoMessage.Message.newBuilder()
            .setSender(senderUsername)
            .setDate(ChatUtils.getCurrentDate())
            .setTime(ChatUtils.getCurrentTime())
            .setGroup(recipientUsername)
            .setContent(
                ProtoMessage.Content.newBuilder()
                    .setMimeType(ChatUtils.getMimeType(fileName))
                    .setBody(ByteString.copyFrom(fileContent))
                    .setName(fileName)
                    .build()
            )
            .build();
            
        byte[] serializedMessage = message.toByteArray();
        
        sendMessageToQueueOrExchange(recipientUsername + "_file", serializedMessage);
    }

    private void sendMessageToQueueOrExchange(String recipientUsername, byte[] message) throws IOException {
    try {
        channel.basicPublish("", recipientUsername, null, message);
    } catch (IOException e) {
        System.err.println("Erro ao enviar mensagem para " + recipientUsername + ": " + e.getMessage());
        throw e; 
    }
}
}