#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <stdlib.h>
#include <unistd.h>
#include <stdint.h>
#include <time.h>
#include <errno.h>

#include "api.h"
#include "parser.h"
#include "filesystem.h"
#include "constants.h"

static int req_fd = -1;     // pipe onde vai escrever os pedidos
static int resp_fd = -1;    // pipe de onde vai ler as respostas
static char saved_req_path[MAX_PIPE_PATH_LENGTH];
static char saved_resp_path[MAX_PIPE_PATH_LENGTH];



void pretty_print_cloud_specs(size_t num_servers, size_t ram, size_t disk, double cpus) {
    printf("╔══════════════════════════════════════════╗\n");
    printf("║         CloudIST - Connected!            ║\n");
    printf("╠══════════════════════════════════════════╣\n");
    printf("║                                          ║\n");
    printf("║  Servers       : %-24zu║\n", num_servers);
    printf("║  RAM / Server  : %-24zu║\n", ram);
    printf("║  Disk / Server : %-24zu║\n", disk);
    printf("║  CPUs / Server : %-24.2f║\n", cpus);
    printf("║                                          ║\n");
    printf("╚══════════════════════════════════════════╝\n");
    printf("\n");
}

char *convert_vm_state_to_string(VMState state) {
    switch (state) {
        case VM_STATE_RESERVED:   return "RESERVED";
        case VM_STATE_RUNNING:    return "RUNNING";
        case VM_STATE_TERMINATED: return "TERMINATED";
        default:                  return "UNKNOWN";
    }
}

void print_vm(char * vm_id, char * vm_type_id, size_t server_id, char vm_state) {
    printf("VM ID : %s | VM Type: %s | Server ID: %zu | State: %s\n",
                vm_id,
                vm_type_id,
                server_id,
                convert_vm_state_to_string((VMState) vm_state));
}

int cloudIst_connect(char const* req_pipe_path, char const* resp_pipe_path, char const* server_pipe_path, unsigned int client_id) {
    
    (void) req_pipe_path;
    (void) resp_pipe_path;
    (void) server_pipe_path;
    (void) client_id;

    //TODO: create pipes and connect to the server through the server_pipe_path
    printf("Connect: Implement me pls\n");

    //enunciado tá falando que os  fifos tem q ter o máximo de 40 chars contando o \0
    if(strlen(req_pipe_path) >= MAX_PIPE_PATH_LENGTH || strlen(resp_pipe_path) >= MAX_PIPE_PATH_LENGTH){
        fprintf(stderr, "The pipe name is too long.\n");
        return 1; 
    }

    //se já tiver um a gnt tem largar
    unlink(req_pipe_path);
    unlink(resp_pipe_path);

    //pedi pro chat mostrar como q faz esse mkfifo 
    if (mkfifo(req_pipe_path, 0666) != 0){
        perror("Failed to create request pipe");
        return 1; 
    }
    if (mkfifo(resp_pipe_path, 0666) != 0){
        perror("Failed to create response pipe");
        unlink(req_pipe_path);
        return 1; 
    }

    strcpy(saved_req_path, req_pipe_path); //só pra salvar os nomes
    strcpy(saved_resp_path, resp_pipe_path);

    // ANTIGO: char msg[1 + MAX_PIPE_PATH_LENGTH + MAX_PIPE_PATH_LENGTH + sizeof(unsigned int)];
    char msg[1 + MAX_PIPE_PATH_LENGTH + MAX_PIPE_PATH_LENGTH + sizeof(unsigned int)+ sizeof(pid_t)];      // ACRESCENTADO (Ex. 2): espaço para o PID    memset(msg, 0, sizeof(msg));         // tudo a '\0' pq enunciado pede
    // no enunciado tá isso: (char) OP_CODE=1 | (char[40]) nome do pipe do cliente (para pedidos) | (char[40]) nome do pipe do cliente (para respostas) | unsigned int client_id

    size_t off = 0;
    msg[off] = (char) CONNECT;           // CONNECT = 1, isso eu peguei do api.h
    off += 1;

    strcpy(msg + off, req_pipe_path);    // copia o nome; o resto dos 40 bytes fica com o '\0'
    off += MAX_PIPE_PATH_LENGTH;

    strcpy(msg + off, resp_pipe_path);
    off += MAX_PIPE_PATH_LENGTH;

    memcpy(msg + off, &client_id, sizeof(unsigned int));
    off += sizeof(unsigned int);

    // ACRESCENTADO (Ex. 2): o nosso PID, para o servidor nos poder enviar o SIGUSR1
    pid_t my_pid = getpid();
    memcpy(msg + off, &my_pid, sizeof(pid_t));
    off += sizeof(pid_t);

    int server_fd = open(server_pipe_path, O_WRONLY);
    if (server_fd == -1) {
        perror("Failed to open server pipe");
        unlink(req_pipe_path);
        unlink(resp_pipe_path);
        return 1;
    }

    // acho que aq vai ser o write_all com a mensagem toda
    if (write_all(server_fd, msg, off) != 1) {
        close(server_fd);
        unlink(req_pipe_path);
        unlink(resp_pipe_path);
        return 1;
    }
    close(server_fd);    // já não precisamos do pipe do servidor

    // aparentemente um fifo de leitura fica parado até alguém abrir o de escrita (msm coisa
    // ao contrário),ent a ordem tem q ser igual nos dois.
    resp_fd = open(resp_pipe_path, O_RDONLY);   // 1º: resposta (leitura)
    if (resp_fd == -1) {
        perror("Failed to open response pipe");
        unlink(req_pipe_path);
        unlink(resp_pipe_path);
        return 1;
    }

    req_fd = open(req_pipe_path, O_WRONLY);     // 2º: pedidos (escrita)
    if (req_fd == -1) {
        perror("Failed to open request pipe");
        close(resp_fd);
        unlink(req_pipe_path);
        unlink(resp_pipe_path);
        return 1;
    }

    // TODO: These values should be initialized with data received from the server
    size_t num_servers = 0, ram = 0, disk = 0;
    double cpus = 0.0;

    // Formato do enunciado dnv: result (char) | num_servers | ram | disk | cpus
    char result;
    if (read_all(resp_fd, &result, 1) != 1 ||
        read_all(resp_fd, &num_servers, sizeof(size_t)) != 1 ||
        read_all(resp_fd, &ram, sizeof(size_t)) != 1 ||
        read_all(resp_fd, &disk, sizeof(size_t)) != 1 ||
        read_all(resp_fd, &cpus, sizeof(double)) != 1) {
        fprintf(stderr, "Failed to read connect response.\n");
        close(req_fd);
        close(resp_fd);
        unlink(req_pipe_path);
        unlink(resp_pipe_path);
        return 1;
    }

    if (result != 0) {
        fprintf(stderr, "Server refused the connection.\n");
        close(req_fd);
        close(resp_fd);
        unlink(req_pipe_path);
        unlink(resp_pipe_path);
        return 1;
    }

    //Print server's specifications to stdout
    pretty_print_cloud_specs(num_servers, ram, disk, cpus);
    return 0;
}


int cloudIst_disconnect(void){
    //TODO close pipes
    // acho q eh mais fácil botar aq o q tem q fazer de qualquer maneira 
    // 1- avisar de que vamos embora com o opcode 2 para o servidor
    // 2- fechar os dois pipes com close
    // 3- apagar os dois ficheiros fifo com o unlink 

    if (req_fd == -1 || resp_fd == -1){ // para o caso de não ter conectado ainda
        fprintf(stderr, "It's not connected with the server.\n");
        return 1; 
    }

    //passo um:
    char opcode = (char) DISCONNECT; // o valor tá lá no api.h 
    int failed = 0;

    // serve para avisar o servidor que foi feito o pedido para desconectar e não foi por erro
    if (write_all(req_fd, &opcode, 1) != 1) {
        fprintf(stderr, "Fail to disconnect.\n");
        failed = 1; 
    }

    // passo 2
    close(req_fd);
    close(resp_fd);
    req_fd = -1;
    resp_fd = -1; 

    // passo 3 
    unlink(saved_req_path);
    unlink(saved_resp_path);

    //caso deu merda ao mandar, mostrar erro 
    if (failed){
        return 1;
    }

    printf("Implement me pls\n");
    return 0;
}

int cloudIst_define(VMType vm_type) {
    (void) vm_type;
    //TODO: send define command to the server (through the request pipe) and wait for the response (through the response pipe)
    // ACRESCENTADO --- se nunca houve connect, não há pipes abertos ---
    if (req_fd == -1 || resp_fd == -1) {
        fprintf(stderr, "It's not connected with the server.\n");
        return 1;
    }

    // ACRESCENTADO --- Passo 1: montar a mensagem de pedido ---
    // Formato: OP_CODE | id (40) | input_folder (1024) | exec_path (1024) | ram | disk | cpu
    char msg[1 + MAX_STRING_SIZE + 2 * MAX_PATH_SIZE + 2 * sizeof(size_t) + sizeof(double)];
    memset(msg, 0, sizeof(msg));        // tudo a '\0' (o enunciado pede padding com '\0')

    size_t off = 0;                     // posição onde vamos escrever a seguir

    msg[off] = (char) DEFINE;           // DEFINE = 3, vem do api.h
    off += 1;

    strcpy(msg + off, vm_type.id);      // copia o texto; o resto dos 40 bytes fica a '\0'
    off += MAX_STRING_SIZE;

    strcpy(msg + off, vm_type.input_folder);
    off += MAX_PATH_SIZE;

    strcpy(msg + off, vm_type.exec_path);
    off += MAX_PATH_SIZE;

    memcpy(msg + off, &vm_type.required.ram, sizeof(size_t));
    off += sizeof(size_t);

    memcpy(msg + off, &vm_type.required.disk, sizeof(size_t));
    off += sizeof(size_t);

    memcpy(msg + off, &vm_type.required.cpu, sizeof(double));
    off += sizeof(double);

    // ACRESCENTADO --- Passo 2: enviar o pedido pelo pipe de pedidos ---
    if (write_all(req_fd, msg, off) != 1) {
        fprintf(stderr, "Failed to send define request.\n");
        return 1;
    }

    // ACRESCENTADO --- Passo 3: ler a resposta (1 byte) pelo pipe de respostas ---
    char result;
    if (read_all(resp_fd, &result, 1) != 1) {
        fprintf(stderr, "Failed to read define response.\n");
        return 1;
    }

    // ACRESCENTADO --- Passo 4: traduzir o result (0 = sucesso -> devolve 0; senão 1) ---
    if (result == 0) {
        return 0;
    }
    return 1;

    printf("Implement me pls\n"); //nunca vai ser implementado, em tese
    return 0;
}

int cloudIst_reserve(Reservation reservation) {
    (void) reservation;
    //TODO: send reserve command to the server (through the request pipe) and wait for the response (through the response pipe)
    // ACRESCENTADO --- se nunca houve connect, não há pipes abertos ---
    if (req_fd == -1 || resp_fd == -1) {
        fprintf(stderr, "It's not connected with the server.\n");
        return 1;
    }

    // ACRESCENTADO --- o número de itens tem de caber no array (máximo 32) ---
    if (reservation.items_count == 0 || reservation.items_count > MAX_RESERVATIONS_ITEMS) {
        fprintf(stderr, "Invalid number of items in reservation.\n");
        return 1;
    }

    // ACRESCENTADO --- Passo 1: montar a mensagem de pedido ---
    // O buffer tem o tamanho MÁXIMO possível (32 itens). Só enviamos a parte usada (off).
    // ANTIGO: char msg[1 + MAX_STRING_SIZE + sizeof(size_t)
    // ANTIGO:          + MAX_RESERVATIONS_ITEMS * (MAX_STRING_SIZE + 2 * sizeof(size_t))];
    char msg[1 + MAX_STRING_SIZE + sizeof(size_t)
             + MAX_RESERVATIONS_ITEMS * (MAX_STRING_SIZE + 2 * sizeof(size_t))
             + sizeof(unsigned int)];       // ACRESCENTADO (Ex. 2): espaço para o timeout
    memset(msg, 0, sizeof(msg));

    size_t off = 0;

    msg[off] = (char) RESERVE;          // RESERVE = 4, vem do api.h
    off += 1;

    strcpy(msg + off, reservation.id);  // id da reserva (40 bytes)
    off += MAX_STRING_SIZE;

    memcpy(msg + off, &reservation.items_count, sizeof(size_t));   // quantos itens vêm a seguir
    off += sizeof(size_t);

    // um bloco de 56 bytes por cada item
    for (size_t i = 0; i < reservation.items_count; i++) {
        strcpy(msg + off, reservation.items[i].vm_type_id);
        off += MAX_STRING_SIZE;

        memcpy(msg + off, &reservation.items[i].amount, sizeof(size_t));
        off += sizeof(size_t);

        memcpy(msg + off, &reservation.items[i].server_id, sizeof(size_t));
        off += sizeof(size_t);
    }

    // ACRESCENTADO (Ex. 2): o timeout vai no FIM da mensagem
    memcpy(msg + off, &reservation.timeout, sizeof(unsigned int));
    off += sizeof(unsigned int);

    // ACRESCENTADO --- Passo 2: enviar o pedido (só os `off` bytes usados) ---
    if (write_all(req_fd, msg, off) != 1) {
        fprintf(stderr, "Failed to send reserve request.\n");
        return 1;
    }

    // ACRESCENTADO --- Passo 3: ler a resposta (1 byte) ---
    char result;
    if (read_all(resp_fd, &result, 1) != 1) {
        fprintf(stderr, "Failed to read reserve response.\n");
        return 1;
    }

    // ACRESCENTADO --- Passo 4: 0 = sucesso -> devolve 0; senão devolve 1 ---
    if (result == 0) {
        return 0;
    }
    return 1;

    printf("Implement me pls\n");
    return 0;
}

int cloudIst_run(char *reservation_id) {
    (void) reservation_id;
    //TODO: send run/arranca command to the server (through the request pipe) and wait for the response (through the response pipe)

    // ACRESCENTADO --- se nunca houve connect, não há pipes abertos ---
    if (req_fd == -1 || resp_fd == -1) {
        fprintf(stderr, "It's not connected with the server.\n");
        return 1;
    }

    // ACRESCENTADO --- Passo 1: montar a mensagem de pedido ---
    // Formato: OP_CODE | reservation_id (40 bytes)
    char msg[1 + MAX_STRING_SIZE];
    memset(msg, 0, sizeof(msg));                    // tudo a '\0'

    msg[0] = (char) EXE;                            // EXE = 5, vem do api.h
    strncpy(msg + 1, reservation_id, MAX_STRING_SIZE - 1);   // copia o id (máx. 39 chars)

    // ACRESCENTADO --- Passo 2: enviar o pedido ---
    if (write_all(req_fd, msg, sizeof(msg)) != 1) {
        fprintf(stderr, "Failed to send run request.\n");
        return 1;
    }

    // ACRESCENTADO --- Passo 3: ler a resposta (1 byte) ---
    char result;
    if (read_all(resp_fd, &result, 1) != 1) {
        fprintf(stderr, "Failed to read run response.\n");
        return 1;
    }

    // ACRESCENTADO --- Passo 4: 0 = sucesso -> devolve 0; senão devolve 1 ---
    if (result == 0) {
        return 0;
    }
    return 1;

    printf("Implement me pls\n");
    return 0;
}

int cloudIst_list_vms() {
    //TODO: send List command to the server (through the request pipe) and wait for the response (through the response pipe)

    // ACRESCENTADO --- se nunca houve connect, não há pipes abertos ---
    if (req_fd == -1 || resp_fd == -1) {
        fprintf(stderr, "It's not connected with the server.\n");
        return 1;
    }

    // ACRESCENTADO --- Passo 1: enviar o pedido (só o opcode) ---
    char opcode = (char) LIST;                  // LIST = 6, vem do api.h
    if (write_all(req_fd, &opcode, 1) != 1) {
        fprintf(stderr, "Failed to send list request.\n");
        return 1;
    }

    // ACRESCENTADO --- Passo 2: ler o cabeçalho da resposta: result | num_vms ---
    char result;
    size_t num_vms;
    if (read_all(resp_fd, &result, 1) != 1 ||
        read_all(resp_fd, &num_vms, sizeof(size_t)) != 1) {
        fprintf(stderr, "Failed to read list response.\n");
        return 1;
    }

    if (result != 0) {          // o servidor disse que deu erro (já não vêm VMs)
        return 1;
    }

    // ACRESCENTADO --- Passo 3: ler as VMs, uma de cada vez, e imprimir ---
    for (size_t i = 0; i < num_vms; i++) {
        char vm_id[MAX_VM_ID_STRING];
        char vm_type_id[MAX_STRING_SIZE];
        int vm_client_id;
        size_t server_id;
        char vm_state;

        // mesma ordem em que o servidor escreve
        if (read_all(resp_fd, vm_id, MAX_VM_ID_STRING) != 1 ||
            read_all(resp_fd, vm_type_id, MAX_STRING_SIZE) != 1 ||
            read_all(resp_fd, &vm_client_id, sizeof(int)) != 1 ||
            read_all(resp_fd, &server_id, sizeof(size_t)) != 1 ||
            read_all(resp_fd, &vm_state, 1) != 1) {
            fprintf(stderr, "Failed to read VM from list response.\n");
            return 1;
        }

        // garantir que as strings terminam em '\0'
        vm_id[MAX_VM_ID_STRING - 1] = '\0';
        vm_type_id[MAX_STRING_SIZE - 1] = '\0';

        // a função que já existia no api.c
        print_vm(vm_id, vm_type_id, server_id, vm_state);
    }

    return 0;

    printf("Implement me pls\n");

    //TODO: dont forget to print output to stdout using the format from function print_vm()
    return 0;
}


int send_command(ParsedCommand *cmd) {

    switch (cmd->type) {
        case CMD_DEFINE:
            if (cloudIst_define(cmd->data.vmtype)) {
                fprintf(stderr, "Error defining VM type %s\n", cmd->data.vmtype.id);
            } else {
                fprintf(stdout, "Defined VM %s\n", cmd->data.vmtype.id);
            }
            break;

        case CMD_RESERVE:
            if (cloudIst_reserve(cmd->data.reservation)) {
                fprintf(stderr, "Error making reservation %s\n", cmd->data.reservation.id);
            } else {
                fprintf(stdout, "Reserved %s\n", cmd->data.reservation.id);
            }
            break;

        case CMD_EXECUTE:
            if (cloudIst_run(cmd->data.id)) {
                fprintf(stderr, "Failed to execute reservation %s.\n", cmd->data.id);
            } else {
                printf("Running reservation %s\n", cmd->data.id);
            }
            break;

        case CMD_LIST:
            if (cloudIst_list_vms()) {
                fprintf(stderr, "Failed to list VMs.\n");
            } else {
                printf("show list");
            }
            break;

        case CMD_WAIT:
            if (cmd->data.delay > 0) {
                printf("Waiting...\n");
                struct timespec delay = {
                    .tv_sec = (time_t)(cmd->data.delay / 1000U),
                    .tv_nsec = (long)(cmd->data.delay % 1000U) * 1000000L
                };
                nanosleep(&delay, NULL);
            }
            break;
            
        case CMD_EMPTY:
            break;

        case CMD_HELP: 
            break;

        case CMD_INVALID:
            return 1;

        case EOC:
            return 1;

    }

    return 0;
}
