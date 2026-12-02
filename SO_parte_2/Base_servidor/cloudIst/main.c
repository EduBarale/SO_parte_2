#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
// ACRESCENTADO: includes para FIFOs, open(), signal() e strings
#include <fcntl.h>
#include <signal.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>

#include "parser.h"
#include "datacenter.h"
#include "../common/constants.h"
#include "../common/filesystem.h"

// ACRESCENTADO: códigos das operações (os mesmos do api.h do cliente)
typedef enum {
    CONNECT = 1,
    DISCONNECT = 2,
    DEFINE = 3,
    RESERVE = 4,
    EXE = 5,
    LIST = 6,
    NOOP = 7
} Opcode;

// ACRESCENTADO: atende UM cliente do princípio ao fim (connect -> pedidos -> disconnect)
static void handle_session(DataCenter *dc, const char *req_path, const char *resp_path, unsigned int client_id) {

    // 1) Abrir os pipes do cliente. ORDEM IGUAL À DO CLIENTE:
    //    o cliente abre resp (leitura) e depois req (escrita),
    //    por isso nós abrimos resp (escrita) e depois req (leitura).
    int resp_fd = open(resp_path, O_WRONLY);
    if (resp_fd == -1) {
        perror("Failed to open response pipe");
        return;
    }

    int req_fd = open(req_path, O_RDONLY);
    if (req_fd == -1) {
        perror("Failed to open request pipe");
        close(resp_fd);
        return;
    }

    // 2) Responder ao connect: result | num_servers | ram | disk | cpus
    size_t num_servers = dc->num_servers;
    size_t ram = dc->servers[0].total.ram;      // todos os servidores são iguais
    size_t disk = dc->servers[0].total.disk;
    double cpus = dc->servers[0].total.cpu;

    char answer[1 + 3 * sizeof(size_t) + sizeof(double)];
    size_t off = 0;

    answer[off] = 0;                            // result = 0 -> sucesso
    off += 1;
    memcpy(answer + off, &num_servers, sizeof(size_t));
    off += sizeof(size_t);
    memcpy(answer + off, &ram, sizeof(size_t));
    off += sizeof(size_t);
    memcpy(answer + off, &disk, sizeof(size_t));
    off += sizeof(size_t);
    memcpy(answer + off, &cpus, sizeof(double));
    off += sizeof(double);

    if (write_all(resp_fd, answer, off) != 1) {
        fprintf(stderr, "Failed to send connect response.\n");
        close(req_fd);
        close(resp_fd);
        return;
    }

    datacenter_printf("Client %u connected.\n", client_id);

    // 3) Ciclo da sessão: ler o opcode de cada pedido
    while (1) {
        char opcode;
        int r = read_all(req_fd, &opcode, 1);

        // r == 0 -> o cliente fechou o pipe (EOF); r == -1 -> erro
        if (r != 1) {
            datacenter_printf("Client %u closed the pipes.\n", client_id);
            break;
        }

        if (opcode == DISCONNECT) {
            datacenter_printf("Client %u disconnected.\n", client_id);
            break;
        }

        // ACRESCENTADO --- comando DEFINE ---
        if (opcode == DEFINE) {
            VMType type;
            memset(&type, 0, sizeof(type));     // começa tudo a zero, colocamos para não começar com lixo 

            // 1) Ler os campos, pela mesma ordem em que o cliente os enviou
            if (read_all(req_fd, type.id, MAX_STRING_SIZE) != 1 ||
                read_all(req_fd, type.input_folder, MAX_PATH_SIZE) != 1 ||
                read_all(req_fd, type.exec_path, MAX_PATH_SIZE) != 1 ||
                read_all(req_fd, &type.required.ram, sizeof(size_t)) != 1 ||
                read_all(req_fd, &type.required.disk, sizeof(size_t)) != 1 ||
                read_all(req_fd, &type.required.cpu, sizeof(double)) != 1) {
                datacenter_printf("Client %u: failed to read define request.\n", client_id);
                break;      // sai do ciclo: a sessão acaba
            }

            // garantir que as strings terminam em '\0'
            type.id[MAX_STRING_SIZE - 1] = '\0';
            type.input_folder[MAX_PATH_SIZE - 1] = '\0';
            type.exec_path[MAX_PATH_SIZE - 1] = '\0';

            // 2) Executar o comando (a função que já tinhas da parte 1)
            char result = 0;                    // 0 = sucesso
            if (datacenter_define_VM(dc, &type) != 0) {
                result = 1;                     // qualquer valor != 0 = erro
            } else {
                datacenter_printf("Client %u: VM type %s defined.\n", client_id, type.id);
            }

            // 3) Enviar a resposta (1 byte) pelo pipe de respostas
            if (write_all(resp_fd, &result, 1) != 1) {
                datacenter_printf("Client %u: failed to send define response.\n", client_id);
                break;
            }

            continue;       // volta ao início do ciclo, à espera do próximo pedido
        }

        // Os outros comandos (define, reserve, run, list) ficam para depois.
        // Como ainda não sabemos o tamanho da mensagem, terminamos a sessão.
        datacenter_printf("Client %u: opcode %d not implemented yet.\n", client_id, (int) opcode);
        break;
    }

    // 4) Fechar os nossos lados dos pipes (o cliente apaga os ficheiros FIFO)
    close(req_fd);
    close(resp_fd);
}

int main(int argc, char **argv){
    DataCenter dc;
    if(datacenter_init(&dc)) {
       return 1;
    }

    int result = 1;
    if (argc != 8 ) {
        // ANTIGO: fprintf(stderr, "Usage: %s <servers> <ram> <disk> <cpus> <num_cores> <input_dir> <num_workers>\n", argv[0]);
        fprintf(stderr, "Usage: %s <servers> <ram> <disk> <cpus> <num_cores> <max_clients> <register_fifo>\n", argv[0]);
        goto cleanup;
     }

    size_t servers;
    size_t ram;
    size_t disk;
    double cpu;
    size_t num_cores;
    // ANTIGO: size_t num_workers;
    // ANTIGO: char * input_path;
    size_t max_clients;              // ACRESCENTADO (substitui num_workers)
    char * register_fifo_path;       // ACRESCENTADO (substitui input_path)

    if (parse_size_t_arg(argv[1], &servers) != 0 ||
            parse_size_t_arg(argv[2], &ram) != 0 ||
            parse_size_t_arg(argv[3], &disk) != 0 ||
            parse_double_arg(argv[4], &cpu) != 0 ||
            parse_size_t_arg(argv[5], &num_cores) != 0 ||
            // ANTIGO: parse_size_t_arg(argv[7], &num_workers) != 0 ||
            // ANTIGO: num_cores == 0 || num_workers == 0) {
            parse_size_t_arg(argv[6], &max_clients) != 0 ||
            num_cores == 0 || max_clients == 0) {
        fprintf(stderr, "Invalid command line arguments.\n");
        goto cleanup;
    }

    // ANTIGO: input_path = argv[6];
    register_fifo_path = argv[7];

    // ANTIGO: if (!path_exists(input_path)) {
    // ANTIGO:     fprintf(stderr, "Invalid input path.\n");
    // ANTIGO:     goto cleanup;
    // ANTIGO: }

    Resources resources = {
    .ram = ram,
    .disk = disk,
    .cpu = cpu
    };

    // ANTIGO: if(datacenter_run(&dc, servers, &resources, input_path, num_workers, num_cores) != 0){
    if(datacenter_setup_servers(&dc, servers, &resources, num_cores) != 0){
        fprintf(stderr, "Failed to configure Data Center.\n");
        goto cleanup;
    }

    // ACRESCENTADO: o max_clients só vai ser usado na Etapa 1.2 (threads trabalhadoras)
    (void) max_clients;

    // ACRESCENTADO: se o cliente morrer, escrever no pipe dele daria SIGPIPE e
    // mataria o servidor. Assim o write apenas devolve erro.
    signal(SIGPIPE, SIG_IGN);

    // ACRESCENTADO: criar o FIFO de registo (apaga um antigo que tenha ficado)
    unlink(register_fifo_path);
    if (mkfifo(register_fifo_path, 0666) != 0) {
        perror("Failed to create register FIFO");
        goto cleanup;
    }

    // ACRESCENTADO: abrimos com O_RDWR para o servidor nunca receber EOF quando
    // um cliente fecha o pipe (somos também "escritores", por isso o read só bloqueia)
    int register_fd = open(register_fifo_path, O_RDWR);
    if (register_fd == -1) {
        perror("Failed to open register FIFO");
        unlink(register_fifo_path);
        goto cleanup;
    }

    datacenter_printf("Server ready. Waiting for clients on %s\n", register_fifo_path);

    // ACRESCENTADO: ciclo da tarefa anfitriã (Etapa 1.1: atende um cliente de cada vez)
    while (1) {
        char opcode;
        if (read_all(register_fd, &opcode, 1) != 1) {
            fprintf(stderr, "Failed to read from register FIFO.\n");
            break;
        }

        if (opcode != CONNECT) {
            fprintf(stderr, "Unexpected opcode %d in register FIFO.\n", (int) opcode);
            continue;
        }

        // Resto do pedido: nome req (40) | nome resp (40) | client_id
        char req_path[MAX_PIPE_PATH_LENGTH];
        char resp_path[MAX_PIPE_PATH_LENGTH];
        unsigned int client_id;

        if (read_all(register_fd, req_path, MAX_PIPE_PATH_LENGTH) != 1 ||
            read_all(register_fd, resp_path, MAX_PIPE_PATH_LENGTH) != 1 ||
            read_all(register_fd, &client_id, sizeof(unsigned int)) != 1) {
            fprintf(stderr, "Failed to read connect request.\n");
            break;
        }

        // garantir que as strings terminam em '\0'
        req_path[MAX_PIPE_PATH_LENGTH - 1] = '\0';
        resp_path[MAX_PIPE_PATH_LENGTH - 1] = '\0';

        handle_session(&dc, req_path, resp_path, client_id);
    }

    // ACRESCENTADO: só chegamos aqui se houve um erro grave
    close(register_fd);
    unlink(register_fifo_path);

    // ANTIGO: result = 0;
    // (o ciclo acima não acaba normalmente, por isso "result" continua a 1)

cleanup:
    // Stop the waiter and release Data Center resources on every exit path.
    datacenter_destroy(&dc);
    return result;
}
