package br.ufs.dcomp.ChatRabbitMQ;

import com.rabbitmq.client.Channel;
import java.io.IOException;
import com.rabbitmq.client.*;
import com.rabbitmq.client.AMQP.Queue.DeclareOk;
import java.util.Scanner;
import java.util.concurrent.TimeoutException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import com.google.protobuf.InvalidProtocolBufferException;
import java.io.UnsupportedEncodingException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;


public class Chat3 {
  private static ConnectionFactory factory;
  private static Connection connection;
  private static Channel channel;
  private static String currentGroup = "";
  private static String username;
  private static String recipientUsername = "";
  private static final String DEFAULT_PROMPT = ">> ";
  private static final Scanner scanner = new Scanner(System.in);
  private static RabbitMQManagment rabbitMQManagment = new RabbitMQManagment();
  private static enum UserChoice {
    OLD_USER,
    NEW_USER, 
    EXIT
  }
  private static UserChoice userChoice = UserChoice.NEW_USER;
  
  public static void main(String[] argv) throws Exception {
    userChoice = promptForChooseIfIsOldUser();
    
    switch (userChoice) {
      case OLD_USER:
        handleOldUser();
        break;
      case NEW_USER:
        handleNewUser();
        break;
      case EXIT:
        try {
          rabbitMQManagment.closeConnectionRabbitMQ();
        } catch (IOException e) {
          System.err.println("Erro ao fechar a conexão RabbitMQ: " + e.getMessage());
        }
        closeScanner();
        break;
    }
  }
  
  private static void handleOldUser() {
    username = promptForUsernameQueue();
    
    if (ChatUtils.isExit(username)) {
      try {
        rabbitMQManagment.closeConnectionRabbitMQ();
      } catch (IOException e) {
        System.err.println("Erro ao fechar a conexão RabbitMQ: " + e.getMessage());
      }
  
      closeScanner();
      return;
    }

    openReceivingMessages();
    System.out.println("Bem vindo de volta, " + username);
    System.out.println("Seção aberta para o recebimento de mensagens!");
    
    handleSendingMessages();
  }
  
  private static void handleNewUser() {
    username = promptForUsernameQueue();
        
    if (ChatUtils.isExit(username)) {
      try {
        rabbitMQManagment.closeConnectionRabbitMQ();
      } catch (IOException e) {
        System.err.println("Erro ao fechar a conexão RabbitMQ: " + e.getMessage());
      }
  
      closeScanner();
      return;
    }
    
    try {
      rabbitMQManagment.createUserQueue(username);
      System.out.println("Fila criada com sucesso para o usuário: " + username);
    } catch (IOException e) {
      System.err.println("Erro ao criar fila do usuário: " + e.getMessage());
    }
    
    openReceivingMessages();
    System.out.println("Seção aberta para o recebimento de mensagens!");
    
    handleSendingMessages();
  }
  
  private static void handleSendingMessages() {
    recipientUsername = promptForRecipientUsername();
    
    if (ChatUtils.isExit(recipientUsername)) {
      try {
        rabbitMQManagment.closeConnectionRabbitMQ();
      } catch (IOException e) {
        System.err.println("Erro ao fechar a conexão RabbitMQ: " + e.getMessage());
      }
  
      closeScanner();
      return;
    }
    
    String message = promptForSendMessage();
    while(!ChatUtils.isExit(message)) {
      if (ChatUtils.isExitGroupChat(message, "", false)) {
        message = promptForSendMessage();
        continue;
      };
      
      if (message.startsWith("#")) {
        message = promptForSendMessage();
        continue;
      }
      
      String recipientUsernameWithoutAt = recipientUsername.substring(1);
    
      try {
        rabbitMQManagment.sendMessage(message, recipientUsernameWithoutAt, username);
      } catch (IOException e) {
        System.err.println("2 Erro ao tentar enviar mensagem para " + recipientUsername + ": " + e.getMessage());
      } 
    
      message = promptForSendMessage();
    }
    
    try {
      rabbitMQManagment.closeConnectionRabbitMQ();
    } catch (IOException e) {
      System.err.println("Erro ao fechar a conexão RabbitMQ: " + e.getMessage());
    }
    
    closeScanner();
  }
  
  private static UserChoice promptForChooseIfIsOldUser() {
    String option;
    UserChoice userChoice = UserChoice.NEW_USER;

    while (true) {
      System.out.println("Você quer logar com o seu username ou criar um novo?");
      System.out.println("Escolha uma das opções abaixo: ");
      System.out.println("1. Logar com o meu username");
      System.out.println("2. Criar um novo username");
      System.out.println("3. Sair");
      System.out.print("Opção: ");
      option = scanner.nextLine();

      if (option.equals("3")) {
        System.out.println("Saindo...");
        userChoice = UserChoice.EXIT;
        break;
      }

      if (option.equals("1")) {
        userChoice = userChoice.OLD_USER;
        break;
      } else if (option.equals("2")) {
        userChoice = userChoice.NEW_USER;
        break;
      } else {
        System.out.println("Opção inválida. Por favor, escolha 1, 2 ou 3.");
      }
    }

    return userChoice;
  }
  
  private static String promptForUsernameQueue() {
    String username;
    
    while (true) {
      System.out.println("Informe o seu username (digite 'exit' para sair): ");
      username = scanner.nextLine();
  
      if (ChatUtils.isExit(username, false)) break;
      
      boolean oldUser = userChoice == UserChoice.OLD_USER;
  
      if (rabbitMQManagment.verifyUserQueueExists(username, false)) {
        if (!oldUser) {
          System.out.println("Esse username já está em uso. Por favor, tente um diferente.");
        } else break;
      } else {
        if (oldUser) {
          System.out.println("Esse username não está cadastrado. Por favor, tente um diferente.");
          continue;
        }
        break;
      };
    }
    
    return username;
  }
  
  private static String promptForRecipientUsername() {
    String recipientUsername;
    
    while (true) {
      System.out.print(DEFAULT_PROMPT);
      recipientUsername = scanner.nextLine();
  
      if (ChatUtils.isExit(recipientUsername)) break;
      
      if (!ChatUtils.isRecipientUsernameValid(recipientUsername)) continue;
      
      String recipientUsernameWithoutAt = recipientUsername.substring(1);
      
      if (recipientUsernameWithoutAt.equals(username)) {
        System.out.println("Você não pode enviar mensagens para você mesmo. Por favor, tente um usuário que não seja você.");
        continue;
      }
      
      if (rabbitMQManagment.verifyUserQueueExists(recipientUsernameWithoutAt)) break;
    }
    
    return recipientUsername;
  }

  private static String promptForSendMessage() {
    String message;
    String groupName;
    String userToAdd;
    
    while (true) {
      System.out.print(recipientUsername + DEFAULT_PROMPT);
      message = scanner.nextLine();
  
      if (ChatUtils.isExit(message, false)) break;
      
      if (message.startsWith("@")) {
        if (!ChatUtils.isRecipientUsernameValid(message)) continue;
        
        String recipientUsernameWithoutAt = message.substring(1);
        
        if (recipientUsernameWithoutAt.equals(username)) {
          System.out.println("Você não pode enviar mensagens para você mesmo. Por favor, tente um usuário que não seja você.");
          continue;
        }
        
        if (rabbitMQManagment.verifyUserQueueExists(recipientUsernameWithoutAt)) {
          recipientUsername = message;
          continue;
        }
      } else if (message.startsWith("!")) {
        String[] splittedMessage = message.split(" "); 
        String command = splittedMessage[0].substring(1);
        
        if (!ChatUtils.validCommandForGroups(command)) continue;
        
        switch (command) {
          case "addGroup":
            if (splittedMessage.length != 2) {
              System.out.println("A quantidade de argumentos do comando está incorreta. Por favor, tente novamente.");
              break;
            }
            
            groupName = splittedMessage[1]; 
            
            if (rabbitMQManagment.verifyExchangeExists(groupName)) {
              System.out.println("Um grupo com esse nome já existe. Por favor, tente outro nome.");
              break;
            } 
            
            rabbitMQManagment.createExchange(groupName);
            rabbitMQManagment.addUserQueueToExchangeGroup(username, groupName, username);
            break;
          case "addUser":
            if (splittedMessage.length != 3) {
              System.out.println("A quantidade de argumentos do comando está incorreta. Por favor, tente novamente.");
              break;
            }
            
            groupName = splittedMessage[2]; 
            userToAdd = splittedMessage[1];
              
            if (!rabbitMQManagment.verifyUserQueueExists(userToAdd)) break;
                
            if (rabbitMQManagment.verifyExchangeExists(groupName)) {  
              if (rabbitMQManagment.verifyUserQueueBindingExchangeGroup(userToAdd, groupName)) {
                System.out.println("O usuário '" + userToAdd + "' já está no grupo '" + groupName + "'.");
                break;
              }
              rabbitMQManagment.addUserQueueToExchangeGroup(userToAdd, groupName, username);
            } else {
              System.out.println("Um grupo com esse nome não existe. Por favor, tente outro nome.");
            }
            break;
          case "delFromGroup":
            if (splittedMessage.length != 3) {
              System.out.println("A quantidade de argumentos do comando está incorreta. Por favor, tente novamente.");
              break;
            }
            
            groupName = splittedMessage[2]; 
            userToAdd = splittedMessage[1];
            
            if(!rabbitMQManagment.verifyUserQueueExists(userToAdd)) break;
              
            if (rabbitMQManagment.verifyExchangeExists(groupName)) {
              if (!rabbitMQManagment.verifyUserQueueBindingExchangeGroup(userToAdd, groupName)) {
                System.out.println("O usuário '" + userToAdd + "' não está no grupo '" + groupName + "'.");
                break;
              }
              rabbitMQManagment.removeUserQueueToExchangeGroup(userToAdd, groupName, username);
            } else {
              System.out.println("Um grupo com esse nome não existe. Por favor, tente outro nome.");
            }
            break;
          case "removeGroup":
            if (splittedMessage.length == 2) {
              groupName = splittedMessage[1]; 
              
              if (!rabbitMQManagment.verifyExchangeExists(groupName)) {
                System.out.println("Um grupo com esse nome não existe. Por favor, tente outro nome.");
                break;
              } 
              
              rabbitMQManagment.removeExchange(groupName);
            } else {
              System.out.println("A quantidade de argumentos do comando está incorreta. Por favor, tente novamente.");
            }
            break;
          case "listUsers":
            if (splittedMessage.length == 2) {
              groupName = splittedMessage[1]; 
              
              if (!rabbitMQManagment.verifyUserQueueBindingExchangeGroup(username, groupName)) {
                System.out.println("Você não está no grupo '" + groupName + "'.");
                break;
              }
              
              if (!rabbitMQManagment.verifyExchangeExists(groupName)) {
                System.out.println("Um grupo com esse nome não existe. Por favor, tente outro nome.");
                break;
              } 
              String users = String.join(", ", rabbitMQManagment.getExchangeBindings(groupName));
              System.out.println(users);
            } else {
              System.out.println("A quantidade de argumentos do comando está incorreta. Por favor, tente novamente.");
            }
            break;
          case "upload":
            if (splittedMessage.length < 2) {
                System.out.println("Por favor, forneça o caminho do arquivo para upload.");
                break;
            }
        
            String filePath = splittedMessage[1];  
        
            FileUploadThread fileUploadThread = new FileUploadThread(filePath, recipientUsername, username);
            fileUploadThread.start();  
            break;
          case "listGroups":
            String exchanges = String.join(", ", rabbitMQManagment.getExchanges());
            System.out.println(exchanges);
            break;
        }
        
      } 
      else if (message.startsWith("#")) {
        groupName = message.substring(1);
        
        if (!rabbitMQManagment.verifyExchangeExists(groupName)) {
          System.out.println("Um grupo com esse nome não existe. Por favor, tente outro nome.");
          break;
        }
        
        if (!rabbitMQManagment.verifyUserQueueBindingExchangeGroup(username, groupName)) {
          System.out.println("Você não está no grupo '" + groupName + "', logo não pode ver quem faz parte dele.");
          break;
        }
        
        currentGroup = groupName;
        
        message = promptForSendMessageForGroup(groupName);
        
        currentGroup = "";
        break;
        
      } else break;
    }
    
    return message;
  }
  
  private static String promptForSendMessageForGroup(String groupName) {
    String message;
    
    System.out.println("Para sair do chat do grupo digite 'exit group chat'.");
    while (true) {
      System.out.print("#" + groupName + DEFAULT_PROMPT);
      message = scanner.nextLine();
  
      if (ChatUtils.isExit(message, false)) break;
      if (ChatUtils.isExitGroupChat(message, groupName, true)) break;
      
      if (message.isEmpty()) {
        System.out.println("A mensagem não pode estar vazia. Por favor, tente novamente.");
      } else {
        rabbitMQManagment.sendMessageToExchangeGroup(groupName, message, username);
      }
      
    }
    
    return message;
  }
  
  private static void openReceivingMessages() {
    Consumer consumer = new DefaultConsumer(channel) {
      public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) throws IOException {
        try {
          ProtoMessage.Message message = ProtoMessage.Message.parseFrom(body);

          String sender = message.getSender();
          String date = message.getDate();
          String time = message.getTime();
          String groupName = message.getGroup();
          ProtoMessage.Content content = message.getContent();
          String contentBody = content.getBody().toStringUtf8();
          String contentName = content.getName();


          if (contentName != "") {
              System.out.println(String.format("(%s às %s) Arquivo \"%s\" recebido de @%s !", date, time, contentName, sender));
          } else {
              System.out.println(String.format("\n(%s às %s) %s%s diz: %s", date, time, sender, groupName.isEmpty() ? "" : "#" + groupName, contentBody));
          }

        } catch (InvalidProtocolBufferException e) {
          System.err.println("Erro ao desserializar a mensagem: " + e.getMessage());
          e.printStackTrace();
        }

        // Descomentar a próxima linha para o RabbitMQ remover as mensagens da fila após consumidas.
        // channel.basicAck(envelope.getDeliveryTag(), false);
      }
    };

    try {
      rabbitMQManagment.channel.basicConsume(username, true, consumer);
      rabbitMQManagment.channel.basicConsume(username + "_file", true, consumer);
    } catch (IOException e) {
      System.err.println("Erro ao consumir as mensagens: " + e.getMessage());
    }
  }
  
  private static void closeScanner() {
    scanner.close();
  }
}