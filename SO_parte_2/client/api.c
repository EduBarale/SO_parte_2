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

    //os  fifos tem q ter o máximo de 40 chars contando o \0
    if(strlen(req_pipe_path) >= MAX_PIPE_PATH_LENGTH || strlen(resp_pipe_path) >= MAX_PIPE_PATH_LENGTH){
        fprintf(stderr, "The pipe name is too long.\n");
        return 1; 
    }

    //se já tiver um fifo, liberamos ele
    unlink(req_pipe_path);
    unlink(resp_pipe_path);

    //criação do fifo 
    if (mkfifo(req_pipe_path, 0666) != 0){
        perror("Failed to create request pipe");
        return 1; 
    }
    if (mkfifo(resp_pipe_path, 0666) != 0){
        perror("Failed to create response pipe");
        unlink(req_pipe_path);
        return 1; 
    }

    strcpy(saved_req_path, req_pipe_path); //salva o nome do fifo de requerimento
    strcpy(saved_resp_path, resp_pipe_path); // salva o nome do fifo de resposta

    char msg[1 + MAX_PIPE_PATH_LENGTH + MAX_PIPE_PATH_LENGTH + sizeof(unsigned int)+ sizeof(pid_t)];      // acrescentamos espaço para o PID    
    memset(msg, 0, sizeof(msg));         
    
    size_t off = 0;
    msg[off] = (char) CONNECT;           // CONNECT = 1, que está no api.h
    off += 1;

    strcpy(msg + off, req_pipe_path);    // copia o nome do pipe do cliente pros pedidos
    off += MAX_PIPE_PATH_LENGTH;

    strcpy(msg + off, resp_pipe_path); // copia o nome do pipe do cliente pras respostas
    off += MAX_PIPE_PATH_LENGTH;

    memcpy(msg + off, &client_id, sizeof(unsigned int)); // é o unsigned int client_id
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
    if (req_fd == -1 || resp_fd == -1){ 
        fprintf(stderr, "It's not connected with the server.\n");
        return 1; 
    }

    //avisar o servidor de que o usuário embora com o opcode 2
    char opcode = (char) DISCONNECT; // o valor tá no api.h 
    int failed = 0;

    // serve para avisar o servidor que foi feito o pedido para desconectar e não foi por erro
    if (write_all(req_fd, &opcode, 1) != 1) {
        fprintf(stderr, "Fail to disconnect.\n");
        failed = 1; 
    }

    // fechamento dos pipes
    close(req_fd);
    close(resp_fd);
    req_fd = -1;
    resp_fd = -1; 

    // apagar os dois ficheiros fifo com o unlink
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
    if (req_fd == -1 || resp_fd == -1) {
        fprintf(stderr, "It's not connected with the server.\n");
        return 1;
    }

    // montagem da mensagem de pedido
    // Formato: OP_CODE | id (40) | input_folder (1024) | exec_path (1024) | ram | disk | cpu
    char msg[1 + MAX_STRING_SIZE + 2 * MAX_PATH_SIZE + 2 * sizeof(size_t) + sizeof(double)];
    memset(msg, 0, sizeof(msg));        

    size_t off = 0;                     
    msg[off] = (char) DEFINE;           // DEFINE = 3, vem lá do api.h
    off += 1;

    strcpy(msg + off, vm_type.id);      // copia o id
    off += MAX_STRING_SIZE;

    strcpy(msg + off, vm_type.input_folder); // copia o input folder
    off += MAX_PATH_SIZE;

    strcpy(msg + off, vm_type.exec_path);  // copia a path
    off += MAX_PATH_SIZE;

    memcpy(msg + off, &vm_type.required.ram, sizeof(size_t)); // copia a ram
    off += sizeof(size_t);

    memcpy(msg + off, &vm_type.required.disk, sizeof(size_t)); // copia o disco
    off += sizeof(size_t);

    memcpy(msg + off, &vm_type.required.cpu, sizeof(double)); // copia a cpu
    off += sizeof(double);

    // envia o pedido pelo pipe de pedidos 
    if (write_all(req_fd, msg, off) != 1) {
        fprintf(stderr, "Failed to send define request.\n");
        return 1;
    }

    // lê a resposta pelo pipe de respostas
    char result;
    if (read_all(resp_fd, &result, 1) != 1) {
        fprintf(stderr, "Failed to read define response.\n");
        return 1;
    }

   
    if (result == 0) {
        return 0;
    }
    return 1;

    printf("Implement me pls\n"); //apagar dps 
    return 0;
}

int cloudIst_reserve(Reservation reservation) {
    (void) reservation;
    if (req_fd == -1 || resp_fd == -1) {
        fprintf(stderr, "It's not connected with the server.\n");
        return 1;
    }

    // o número de itens tem que caber no array
    if (reservation.items_count == 0 || reservation.items_count > MAX_RESERVATIONS_ITEMS) {
        fprintf(stderr, "Invalid number of items in reservation.\n");
        return 1;
    }

    // montar a mensagem de pedido
    // Só vai enviar a parte usada (off).
    char msg[1 + MAX_STRING_SIZE + sizeof(size_t)
             + MAX_RESERVATIONS_ITEMS * (MAX_STRING_SIZE + 2 * sizeof(size_t))
             + sizeof(unsigned int)];       // acréscimo do espaço para o timeout
    memset(msg, 0, sizeof(msg));

    size_t off = 0;

    msg[off] = (char) RESERVE;          // RESERVE = 4, vem lá do api.h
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

    // o timeout
    memcpy(msg + off, &reservation.timeout, sizeof(unsigned int));
    off += sizeof(unsigned int);

    //enviar o pedido
    if (write_all(req_fd, msg, off) != 1) {
        fprintf(stderr, "Failed to send reserve request.\n");
        return 1;
    }

    // lê a resposta
    char result;
    if (read_all(resp_fd, &result, 1) != 1) {
        fprintf(stderr, "Failed to read reserve response.\n");
        return 1;
    }

    if (result == 0) {
        return 0;
    }
    return 1;

    printf("Implement me pls\n");
    return 0;
}

int cloudIst_run(char *reservation_id) {
    (void) reservation_id;
    if (req_fd == -1 || resp_fd == -1) {
        fprintf(stderr, "It's not connected with the server.\n");
        return 1;
    }

    // monta a mensagem de pedido
    char msg[1 + MAX_STRING_SIZE];
    memset(msg, 0, sizeof(msg));                    

    msg[0] = (char) EXE;                            // EXE = 5, vem do api.h
    strncpy(msg + 1, reservation_id, MAX_STRING_SIZE - 1);   // copia o id 

    // envia o pedido 
    if (write_all(req_fd, msg, sizeof(msg)) != 1) {
        fprintf(stderr, "Failed to send run request.\n");
        return 1;
    }

    // lê a resposta
    char result;
    if (read_all(resp_fd, &result, 1) != 1) {
        fprintf(stderr, "Failed to read run response.\n");
        return 1;
    }

    if (result == 0) {
        return 0;
    }
    return 1;

    printf("Implement me pls\n");
    return 0;
}

int cloudIst_list_vms() {
    if (req_fd == -1 || resp_fd == -1) {
        fprintf(stderr, "It's not connected with the server.\n");
        return 1;
    }

    // envia o pedido
    char opcode = (char) LIST;                  // LIST = 6, vem do api.h
    if (write_all(req_fd, &opcode, 1) != 1) {
        fprintf(stderr, "Failed to send list request.\n");
        return 1;
    }

    // lê o cabeçalho da resposta: result | num_vms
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

    // lê as VMs, uma de cada vez, e dps imprime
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

        vm_id[MAX_VM_ID_STRING - 1] = '\0';
        vm_type_id[MAX_STRING_SIZE - 1] = '\0';

        print_vm(vm_id, vm_type_id, server_id, vm_state);
    }

    return 0;

    printf("Implement me pls\n");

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
