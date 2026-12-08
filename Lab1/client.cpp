// client.cpp
// Publish-Subscribe client – Assignment 1 i Assignment 2

#include <iostream>
#include <cstring>
#include <thread>
#include <mutex>
#include <string>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#define PORT 8080
#define BUFFER_SIZE 1024

// Štiti ispis u terminal jer glavna i prijamna dretva mogu ispisivati
// u isto vrijeme.
std::mutex output_mutex;

// Pouzdano šalje cijeli tekst preko socketa.
bool send_all(int socket_fd, const std::string& message) {
  std::size_t total_sent = 0;

  while (total_sent < message.size()) {
    int bytes_sent = send(socket_fd,
                          message.c_str() + total_sent,
                          message.size() - total_sent, 0);

    if (bytes_sent <= 0) {
      return false;
    }

    total_sent += static_cast<std::size_t>(bytes_sent);
  }

  return true;
}

// Ova dretva stalno čeka poruke koje server šalje klijentu.
// Zbog nje korisnik može istovremeno tipkati naredbe i primati objave.
void receive_messages(int client_fd) {
  char buffer[BUFFER_SIZE];
  std::string pending_data;

  while (true) {
    int bytes_received = recv(client_fd, buffer, BUFFER_SIZE, 0);

    if (bytes_received <= 0) {
      std::lock_guard<std::mutex> lock(output_mutex);
      std::cout << "\nServer disconnected.\n";
      break;
    }

    pending_data.append(buffer, bytes_received);

    // Ispisujemo potpune poruke koje završavaju znakom novog retka.
    std::size_t newline_position;

    while ((newline_position = pending_data.find('\n')) != std::string::npos) {
      std::string message = pending_data.substr(0, newline_position);
      pending_data.erase(0, newline_position + 1);

      std::lock_guard<std::mutex> lock(output_mutex);
      std::cout << "\n" << message << "\n> " << std::flush;
    }
  }
}

int main() {
  // Kreiranje TCP socketa
  int client_fd = socket(AF_INET, SOCK_STREAM, 0);

  if (client_fd < 0) {
    std::cerr << "Socket creation failed.\n";
    return 1;
  }

  // Adresa servera: localhost (127.0.0.1), port 8080.
  // IP adresu treba prilagoditi IMUNES-U (npr. 10.0.0.1)

  sockaddr_in server_address = {};
  server_address.sin_family = AF_INET;
  server_address.sin_port = htons(PORT);
  inet_pton(AF_INET, "127.0.0.1", &server_address.sin_addr);

  // Uspostavljanje TCP veze sa serverom.
  if (connect(client_fd, (sockaddr*)&server_address,
              sizeof(server_address)) == 0) {
    std::cout << "Connected to the server at 127.0.0.1:"
              << PORT << "\n";
  } else {
    std::cerr << "Failed to connect to the server.\n";
    close(client_fd);
    return 1;
  }

  std::cout << "Type HELP to see available commands.\n";

  // Prijamna dretva omogućuje primanje poruka u bilo kojem trenutku.
  std::thread receiver(receive_messages, client_fd);

  // Glavna dretva čita naredbe koje korisnik upisuje.
  std::string command;

  while (true) {
    {
      std::lock_guard<std::mutex> lock(output_mutex);
      std::cout << "> " << std::flush;
    }

    if (!std::getline(std::cin, command)) {
      break;
    }

    // exit zatvara klijentsku aplikaciju.
    if (command == "exit") {
      std::cout << "Closing connection...\n";
      break;
    }

    if (command.empty()) {
      continue;
    }

    // '\n' označava kraj naredbe. Server po tome prepoznaje
    // gdje jedna naredba završava, a sljedeća počinje.
    if (!send_all(client_fd, command + "\n")) {
      std::cerr << "Failed to send command.\n";
      break;
    }
  }

  // Prekidamo komunikaciju kako bi recv() u prijamnoj dretvi završio.
  shutdown(client_fd, SHUT_RDWR);

  // Čekamo da prijamna dretva završi prije zatvaranja programa.
  if (receiver.joinable()) {
    receiver.join();
  }

  close(client_fd);

  std::cout << "Client shut down.\n";
  return 0;
}
