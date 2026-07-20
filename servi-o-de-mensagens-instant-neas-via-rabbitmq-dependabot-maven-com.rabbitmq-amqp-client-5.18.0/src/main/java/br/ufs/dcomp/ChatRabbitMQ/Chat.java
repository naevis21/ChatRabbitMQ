package br.ufs.dcomp.ChatRabbitMQ;

import com.rabbitmq.client.Channel;
import java.io.IOException;
import com.rabbitmq.client.*;
import java.util.Scanner;
import java.util.concurrent.TimeoutException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.io.UnsupportedEncodingException;


public class Chat {
  private static ConnectionFactory factory;
  private static Connection connection;
  private static Channel channel;
  private static String username;
  private static String recipientUsername = "";
  private static final String DEFAULT_PROMPT = ">> ";
  private static final Scanner scanner = new Scanner(System.in);
  private static enum UserChoice {
    OLD_USER,
    NEW_USER, 
    EXIT
  }
  private static UserChoice userChoice = UserChoice.NEW_USER;
  
  
  public static void main(String[] argv) throws Exception {
    setupConnectionRabbitMQ();
    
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
          closeConnectionRabbitMQ();
        } catch (IOException e) {
          System.err.println("Erro ao fechar a conexão RabbitMQ: " + e.getMessage());
        }
        closeScanner();
        break;
    }
  
  }
  
  private static void handleOldUser() {
    username = promptForUsernameQueue();
    
    if (isExit(username)) {
      try {
        closeConnectionRabbitMQ();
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
        
    if (isExit(username)) {
      try {
        closeConnectionRabbitMQ();
      } catch (IOException e) {
        System.err.println("Erro ao fechar a conexão RabbitMQ: " + e.getMessage());
      }
  
      closeScanner();
      return;
    }
    
    try {
      createUserQueue();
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
    
    if (isExit(recipientUsername)) {
      try {
        closeConnectionRabbitMQ();
      } catch (IOException e) {
        System.err.println("Erro ao fechar a conexão RabbitMQ: " + e.getMessage());
      }
  
      closeScanner();
      return;
    }
    
    String message = promptForSendMessage();
    while(!isExit(message)) {
      String recipientUsernameWithoutAt = recipientUsername.substring(1);
    
      try {
        sendMessage(message, recipientUsernameWithoutAt);
      } catch (IOException e) {
        System.err.println("2 Erro ao tentar enviar mensagem para " + recipientUsername + ": " + e.getMessage());
      } 
    
      message = promptForSendMessage();
    }
    
    try {
      closeConnectionRabbitMQ();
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
  
      if (isExit(username)) {
        System.out.println("Saindo...");
        break;
      }
      
      boolean oldUser = userChoice == UserChoice.OLD_USER;
  
      try {
        if (verifyUserQueueExists(username)) {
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
      } catch (IOException e) {
        System.err.println("Erro ao verificar a fila do usuário: " + e.getMessage());
        break; 
      }
    }
    
    return username;
  }
  
  private static String promptForRecipientUsername() {
    String recipientUsername;
    
    while (true) {
      System.out.print(DEFAULT_PROMPT);
      recipientUsername = scanner.nextLine();
  
      if (isExit(recipientUsername)) {
        System.out.println("Saindo...");
        break;
      }
      
      if (!isRecipientUsernameValid(recipientUsername)) continue;
      
      String recipientUsernameWithoutAt = recipientUsername.substring(1);
      
      if (recipientUsernameWithoutAt.equals(username)) {
        System.out.println("Você não pode enviar mensagens para você mesmo. Por favor, tente um usuário que não seja você.");
        continue;
      }
      
      try {
        if (verifyUserQueueExists(recipientUsernameWithoutAt)) {
          break;
        } else {
          System.out.println("Esse username não está cadastrado. Por favor, tente um diferente.");
        };
      } catch (IOException e) {
        System.err.println("Erro ao verificar a fila do usuário: " + e.getMessage());
        break; 
      }
    }
    
    return recipientUsername;
  }
  
  private static String promptForSendMessage() {
    String message;
    
    while (true) {
      System.out.print(recipientUsername + DEFAULT_PROMPT);
      message = scanner.nextLine();
  
      if (isExit(message)) {
        System.out.println("Saindo...");
        break;
      }
      
      if (message.startsWith("@")) {
        if (!isRecipientUsernameValid(message)) continue;
        
        String recipientUsernameWithoutAt = message.substring(1);
        
        if (recipientUsernameWithoutAt.equals(username)) {
          System.out.println("Você não pode enviar mensagens para você mesmo. Por favor, tente um usuário que não seja você.");
          continue;
        }
        
        try {
          if (verifyUserQueueExists(recipientUsernameWithoutAt)) {
            recipientUsername = message;
            continue;
          } else {
            System.out.println("Esse username não está cadastrado. Por favor, tente um diferente.");
          };
        } catch (IOException e) {
          System.err.println("Erro ao verificar a fila do usuário: " + e.getMessage());
          break; 
        }
      } else break;
    }
    
    return message;
  }
  
  private static void openReceivingMessages() {
    Consumer consumer = new DefaultConsumer(channel) {
      public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body)           throws IOException {

        String message = new String(body, "UTF-8");
        System.out.println("\n" + message);
        
        System.out.print(recipientUsername.isEmpty() ? DEFAULT_PROMPT : recipientUsername + DEFAULT_PROMPT);

        // Descomentar a proxima linha para o RabbitMQ remover as msg da fila após cosumidas.
        // channel.basicAck(envelope.getDeliveryTag(), false);
      }
    };
    
    try {
      // O segundo parâmetro é o "autoAck", fazendo com que não seja necessária a chamada do channel.basicAck.
      channel.basicConsume(username, true, consumer);
    } catch (IOException e) {
      System.err.println("Erro ao consumir as mensagens: " + e.getMessage());
    }
  }
  
  private static String getFormattedCurrentDateTime() {
    LocalDateTime now = LocalDateTime.now();
    DateTimeFormatter formatter = DateTimeFormatter.ofPattern("dd/MM/yyyy 'às' HH:mm");
    return "(" + now.format(formatter) + ") ";
  }
  
  private static void sendMessage(String message, String recipientUsername) throws IOException {
    String formattedMessage = getFormattedCurrentDateTime() + username + " diz: " + message;
    
    try {
      byte[] messageInBytes = formattedMessage.getBytes("UTF-8");
      channel.basicPublish("", recipientUsername, null, messageInBytes);
    } catch (IOException e) {
      System.err.println("Erro ao tentar enviar mensagem para " + recipientUsername + ": " + e.getMessage());
    }
  }
  
  
  private static boolean isRecipientUsernameValid(String recipientUsername) {
    if (recipientUsername.isEmpty()) {
      System.out.println("O nome de usuário não pode estar vazio. Por favor, tente novamente.");
      return false;
    }
    
    if (recipientUsername.startsWith("@")) {
      if (recipientUsername.contains(" ")) {
        System.out.println("O nome de usuário não pode conter espaços. Por favor, tente novamente.");
        return false;
      }
      return true;
    } else {
      System.out.println("O nome de usuário deve começar com '@' e não pode estar vazio. Por favor, tente novamente.");
      return false;
    }
  }
  
  
  private static void setupConnectionRabbitMQ() throws IOException {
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
  
  private static void closeConnectionRabbitMQ() throws IOException {
    try {
      channel.close();
      connection.close();
    } catch (IOException | TimeoutException e) {
      System.err.println("Erro ao tentar fechar a conexão com o RabbitMQ: " + e.getMessage());
    }
  }
  
  private static void closeScanner() {
    scanner.close();
  }
  
  
  private static void createUserQueue() throws IOException {
     try {
      channel.queueDeclare(username, true, false, false, null);
    } catch (IOException e) {
      System.err.println("Erro ao criar a fila do usuário: " + e.getMessage());
    }
  }
  
  private static boolean verifyUserQueueExists(String username) throws IOException {
    // https://www.rabbitmq.com/client-libraries/java-api-guide#passive-declaration
    boolean queueExists = false;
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
    
    return queueExists;
  }
  
  private static boolean isExit(String input) {
    return "exit".equalsIgnoreCase(input);
  }
}