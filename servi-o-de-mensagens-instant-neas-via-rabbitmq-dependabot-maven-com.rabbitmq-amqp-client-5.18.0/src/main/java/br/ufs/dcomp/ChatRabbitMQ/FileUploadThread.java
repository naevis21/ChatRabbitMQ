package br.ufs.dcomp.ChatRabbitMQ;

import java.io.File;

public class FileUploadThread extends Thread {
    private String filePath;
    private String recipientUsername;
    private String username;

    public FileUploadThread(String filePath, String recipientUsername, String username) {
        this.filePath = filePath;
        this.recipientUsername = recipientUsername.substring(1);;
        this.username = username;
    }
    
    @Override
    public void run() {
        File file = new File(filePath);

        System.out.println("\nEnviando \"" + file.getName() + "\" para @" +
            (recipientUsername.isEmpty() ? "grupo" : recipientUsername) + ".");
        System.out.print("@" + recipientUsername + ">> ");

        try {
            RabbitMQManagment rabbitMQManagment = new RabbitMQManagment();
            byte[] fileContent = ChatUtils.readFileToByteArray(file);
            rabbitMQManagment.sendFile(fileContent, file.getName(), recipientUsername, username);
            System.out.println("\nArquivo \"" + file.getName() + "\" foi enviado para @" + recipientUsername + " !");
            System.out.print("@" + recipientUsername + ">> ");
            
        } catch (Exception e) {
            System.err.println("Erro ao enviar o arquivo: " + e.getMessage());
        }
    }
}
