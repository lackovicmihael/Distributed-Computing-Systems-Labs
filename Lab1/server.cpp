// server.cpp
// Publish-Subscribe server – Assignment 1 i Assignment 2

#include <iostream>
#include <cstring>
#include <thread>
#include <vector>
#include <map>
#include <memory>
#include <mutex>
#include <algorithm>
#include <sstream>
#include <csignal>
#include <cerrno>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>

#define PORT 8080
#define BUFFER_SIZE 1024

// Jedan objekt predstavlja jednog spojenog klijenta.
// send_mutex sprječava da dvije dretve istovremeno šalju podatke
// na isti socket i tako pomiješaju poruke.
struct Client {
  int socket_fd;
  std::mutex send_mutex;
  bool active;

  explicit Client(int fd) : socket_fd(fd), active(true) {}
};

// Mapa povezuje naziv teme s listom klijenata koji su na nju pretplaćeni.
// Primjer: topics["news"] sadrži sve klijente pretplaćene na "news".
std::map<std::string, std::vector<std::shared_ptr<Client>>> topics;

// Mutex štiti mapu topics jer više klijentskih dretvi može istovremeno
// izvršavati SUBSCRIBE, UNSUBSCRIBE, PUBLISH i uklanjanje klijenata.
std::mutex topics_mutex;

// send() ne mora poslati sve bajtove odjednom.
// Ova funkcija ponavlja slanje dok ne pošalje cijelu poruku ili dođe do greške.
bool send_all(int socket_fd, const std::string& message) {
  std::size_t total_sent = 0;

  while (total_sent < message.size()) {
    ssize_t bytes_sent = send(socket_fd,
                              message.c_str() + total_sent,
                              message.size() - total_sent, 0);

    if (bytes_sent <= 0) {
      return false;
    }

    total_sent += static_cast<std::size_t>(bytes_sent);
  }

  return true;
}

// Slanje jednome klijentu. Mutex je vezan uz klijenta, pa se poruke
// prema istom klijentu šalju jedna za drugom.
bool send_to_client(const std::shared_ptr<Client>& client,
                    const std::string& message) {
  std::lock_guard<std::mutex> lock(client->send_mutex);

  // Klijent je možda prekinuo vezu dok je poruka čekala na slanje.
  if (!client->active) {
    return false;
  }

  return send_all(client->socket_fd, message);
}

// Assignment 1: dodavanje klijenta na određenu temu.
void subscribe_client(const std::shared_ptr<Client>& client,
                      const std::string& topic) {
  if (topic.empty()) {
    send_to_client(client, "ERROR: Topic cannot be empty.\n");
    return;
  }

  bool already_subscribed = false;

  {
    // Zaključavamo mapu jer mijenjamo zajedničku strukturu podataka.
    std::lock_guard<std::mutex> lock(topics_mutex);

    // topics[topic] dohvaća listu pretplatnika ili stvara novu listu.
    auto& subscribers = topics[topic];

    // Provjera da isti klijent ne bude dodan više puta.
    auto it = std::find(subscribers.begin(), subscribers.end(), client);

    if (it == subscribers.end()) {
      subscribers.push_back(client);
    } else {
      already_subscribed = true;
    }
  } // Mutex se ovdje automatski otključava.

  if (already_subscribed) {
    send_to_client(client, "Already subscribed to topic: " + topic + "\n");
  } else {
    send_to_client(client, "Subscribed to topic: " + topic + "\n");
  }
}

// Assignment 2: uklanjanje klijenta s određene teme.
void unsubscribe_client(const std::shared_ptr<Client>& client,
                        const std::string& topic) {
  bool was_subscribed = false;

  {
    std::lock_guard<std::mutex> lock(topics_mutex);

    auto topic_it = topics.find(topic);

    if (topic_it != topics.end()) {
      auto& subscribers = topic_it->second;
      auto old_size = subscribers.size();

      // remove_if označava klijenta za uklanjanje, a erase ga briše iz vektora.
      subscribers.erase(
        std::remove(subscribers.begin(), subscribers.end(), client),
        subscribers.end()
      );

      was_subscribed = (subscribers.size() != old_size);

      // Ako više nema pretplatnika, uklanjamo praznu temu iz mape.
      if (subscribers.empty()) {
        topics.erase(topic_it);
      }
    }
  }

  if (was_subscribed) {
    send_to_client(client, "Unsubscribed from topic: " + topic + "\n");
  } else {
    send_to_client(client, "You were not subscribed to topic: " + topic + "\n");
  }
}

// Assignment 1: objava poruke na temu.
// Server kopira listu pretplatnika pod mutexom, a slanje radi nakon
// otključavanja mape kako sporo slanje jednom klijentu ne bi blokiralo sve.
void publish_message(const std::shared_ptr<Client>& sender,
                     const std::string& topic,
                     const std::string& message) {
  std::vector<std::shared_ptr<Client>> subscribers_copy;

  {
    std::lock_guard<std::mutex> lock(topics_mutex);

    auto topic_it = topics.find(topic);

    if (topic_it != topics.end()) {
      subscribers_copy = topic_it->second;
    }
  }

  if (subscribers_copy.empty()) {
    send_to_client(sender, "No subscribers for topic: " + topic + "\n");
    return;
  }

  // Poruka sadrži naziv teme kako bi primatelj znao odakle dolazi.
  std::string outgoing_message =
      "[Topic: " + topic + "] " + message + "\n";

  // Prosljeđujemo poruku svim klijentima koji su pretplaćeni na temu.
  for (const auto& subscriber : subscribers_copy) {
    send_to_client(subscriber, outgoing_message);
  }

  send_to_client(sender, "Message published to topic: " + topic + "\n");
}

// Uklanjanje klijenta nakon prekida veze.
// Klijent se mora ukloniti iz svih tema kako u mapama ne bi ostale
// reference na klijenta koji više nije spojen.
void remove_client(const std::shared_ptr<Client>& client) {
  {
    std::lock_guard<std::mutex> lock(topics_mutex);

    for (auto topic_it = topics.begin(); topic_it != topics.end();) {
      auto& subscribers = topic_it->second;

      subscribers.erase(
        std::remove(subscribers.begin(), subscribers.end(), client),
        subscribers.end()
      );

      if (subscribers.empty()) {
        topic_it = topics.erase(topic_it);
      } else {
        ++topic_it;
      }
    }
  }

  // Zaključavanje osigurava da se socket ne zatvori usred slanja poruke.
  {
    std::lock_guard<std::mutex> lock(client->send_mutex);

    if (client->active) {
      client->active = false;
      shutdown(client->socket_fd, SHUT_RDWR);
      close(client->socket_fd);
    }
  }

  std::cout << "Client disconnected.\n";
}

// Obrada jedne naredbe koju je klijent poslao serveru.
void process_command(const std::shared_ptr<Client>& client,
                     const std::string& command) {
  std::istringstream input(command);
  std::string operation;
  input >> operation;

  if (operation == "SUBSCRIBE") {
    std::string topic;
    input >> topic;

    if (topic.empty()) {
      send_to_client(client, "ERROR: Usage: SUBSCRIBE <topic>\n");
    } else {
      subscribe_client(client, topic);
    }
  }
  else if (operation == "UNSUBSCRIBE") {
    std::string topic;
    input >> topic;

    if (topic.empty()) {
      send_to_client(client, "ERROR: Usage: UNSUBSCRIBE <topic>\n");
    } else {
      unsubscribe_client(client, topic);
    }
  }
  else if (operation == "PUBLISH") {
    std::string topic;
    input >> topic;

    // getline uzima ostatak retka kao poruku, uključujući razmake.
    std::string message;
    std::getline(input, message);

    // Uklanjamo razmake s početka poruke.
    std::size_t first = message.find_first_not_of(" \t");
    if (first == std::string::npos) {
      message.clear();
    } else {
      message.erase(0, first);
    }

    if (topic.empty() || message.empty()) {
      send_to_client(client,
        "ERROR: Usage: PUBLISH <topic> <message>\n");
    } else {
      publish_message(client, topic, message);
    }
  }
  else if (operation == "HELP") {
    send_to_client(client,
      "Available commands:\n"
      "SUBSCRIBE <topic>\n"
      "UNSUBSCRIBE <topic>\n"
      "PUBLISH <topic> <message>\n"
      "HELP\n"
      "exit\n");
  }
  else {
    send_to_client(client, "ERROR: Unknown command. Type HELP.\n");
  }
}

// Ova funkcija radi u zasebnoj dretvi za svakog klijenta.
// Čita podatke sve dok se klijent ne odspoji.
void handle_client(std::shared_ptr<Client> client) {
  char buffer[BUFFER_SIZE];

  // TCP je tok bajtova: jedan recv() ne mora primiti cijelu naredbu.
  // Zato spremamo primljene podatke dok ne naiđemo na '\n'.
  std::string pending_data;

  while (true) {
    int bytes_received = recv(client->socket_fd, buffer, BUFFER_SIZE, 0);

    if (bytes_received <= 0) {
      std::cout << "Client disconnected.\n";
      break;
    }

    pending_data.append(buffer, bytes_received);

    std::size_t newline_position;

    // Obradimo sve potpune naredbe koje su trenutačno u međuspremniku.
    while ((newline_position = pending_data.find('\n')) != std::string::npos) {
      std::string command = pending_data.substr(0, newline_position);
      pending_data.erase(0, newline_position + 1);

      // Uklanjanje '\r' potrebno je ako klijent šalje Windows CRLF završetak retka.
      if (!command.empty() && command.back() == '\r') {
        command.pop_back();
      }

      if (!command.empty()) {
        process_command(client, command);
      }
    }
  }

  remove_client(client);
}

int main() {
  // Sprječava gašenje cijelog servera ako pokušamo poslati poruku
  // klijentu koji je upravo prekinuo vezu.
  std::signal(SIGPIPE, SIG_IGN);

  // Kreiranje TCP socketa – ista osnova kao u profesorovom primjeru.
  int server_fd = socket(AF_INET, SOCK_STREAM, 0);

  if (server_fd < 0) {
    std::cerr << "Socket creation failed.\n";
    return 1;
  }

  // Omogućuje ponovno korištenje porta nakon ponovnog pokretanja servera.
  int option_value = 1;
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR,
             &option_value, sizeof(option_value));

  // Definiranje adrese servera i porta.
  sockaddr_in address = {};
  address.sin_family = AF_INET;
  address.sin_port = htons(PORT);
  address.sin_addr.s_addr = INADDR_ANY;

  if (bind(server_fd, (sockaddr*)&address, sizeof(address)) < 0) {
    std::cerr << "Bind failed.\n";
    close(server_fd);
    return 1;
  }

  // Server počinje čekati zahtjeve za povezivanje.
  if (listen(server_fd, 10) < 0) {
    std::cerr << "Listen failed.\n";
    close(server_fd);
    return 1;
  }

  std::cout << "Publish-Subscribe server is running on port "
            << PORT << " and waiting for connections...\n";

  // Glavna dretva prihvaća nove klijente.
  while (true) {
    int client_fd = accept(server_fd, nullptr, nullptr);

    if (client_fd < 0) {
      if (errno == EINTR) {
        continue;
      }
      std::cerr << "Accept failed.\n";
      continue;
    }

    std::cout << "Client connected.\n";

    // Svaki klijent dobiva svoj objekt i zasebnu dretvu.
    std::shared_ptr<Client> client = std::make_shared<Client>(client_fd);

    // detach() omogućuje glavnoj dretvi da nastavi prihvaćati nove klijente.
    std::thread(handle_client, client).detach();
  }

  close(server_fd);
  return 0;
}
