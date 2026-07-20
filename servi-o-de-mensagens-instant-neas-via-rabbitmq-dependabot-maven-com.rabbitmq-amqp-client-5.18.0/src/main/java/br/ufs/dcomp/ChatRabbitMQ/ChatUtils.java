package br.ufs.dcomp.ChatRabbitMQ;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.io.File;
import java.nio.file.Files;
import java.io.FileInputStream;
import java.io.IOException;
import java.text.SimpleDateFormat;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

public class ChatUtils {
  private static final List<String> validCommandsForGroups = Arrays.asList("addGroup", "addUser", "delFromGroup", "removeGroup", "listUsers", "listGroups", "upload");
    
  public static String getFormattedCurrentDateTime() {
    LocalDateTime now = LocalDateTime.now();
    DateTimeFormatter formatter = DateTimeFormatter.ofPattern("dd/MM/yyyy 'às' HH:mm");
    return "(" + now.format(formatter) + ") ";
  }
  
  public static String getCurrentTime() {
    LocalDateTime now = LocalDateTime.now();
    DateTimeFormatter formatter = DateTimeFormatter.ofPattern("HH:mm");
    return now.format(formatter);
  }
  
  public static String getCurrentDate() {
    LocalDateTime now = LocalDateTime.now();
    DateTimeFormatter formatter = DateTimeFormatter.ofPattern("dd/MM/yyyy");
    return now.format(formatter);
  }
  
  public static boolean isExit(String input) {
    return isExit(input, true);
  }
  
  public static boolean isExit(String input, boolean printExitingMessage) {
    boolean isExitString = "exit".equalsIgnoreCase(input);
    
    if (isExitString && printExitingMessage) System.out.println("Saindo...");
    
    return isExitString;
  }
  
  public static boolean isExitGroupChat(String input, String groupName, boolean printMessageExitingGroup) {
    boolean isExitGroupString = "exit group chat".equalsIgnoreCase(input);
    
    if (isExitGroupString && printMessageExitingGroup) System.out.println("Saindo do chat do grupo '" + groupName + "'...");
    
    return isExitGroupString;
  }
  
  public static boolean isRecipientUsernameValid(String recipientUsername) {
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
  
  public static boolean validCommandForGroups(String command) {
    boolean validCommand = validCommandsForGroups.contains(command);
    
    if (!validCommand) {
      System.out.println("O comando está incorreto. Por favor, tente novamente");
    }
    
    return validCommand;
  }
  
  public static byte[] readFileToByteArray(File file) throws IOException {
        byte[] fileContent = new byte[(int) file.length()];
        try (FileInputStream fis = new FileInputStream(file)) {
            fis.read(fileContent);
        }
        return fileContent;
    }
    
  public static String getMimeType(String fileName) throws IOException{
    Path source = Paths.get(fileName);
        String tipoMime = Files.probeContentType(source);
        return tipoMime;
    }
}