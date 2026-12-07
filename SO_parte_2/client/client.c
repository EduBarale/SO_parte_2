#include "parser.h"
#include "api.h"
#include "constants.h"

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <fcntl.h>
#include <string.h>
#include <signal.h>
#include <errno.h>

/// ACRESCENTADO (Ex. 2): 0 = tudo normal; 1 = o servidor avisou-nos do timeout.
// "volatile" -> pode mudar a qualquer momento (é o handler que a muda)
// "sig_atomic_t" -> é um inteiro que se pode escrever de forma segura num handler
static volatile sig_atomic_t timeout_received = 0;

// ACRESCENTADO (Ex. 2): corre sozinha quando chega o SIGUSR1. Só liga a flag.
static void handle_sigusr1(int sig) {
    (void) sig;
    timeout_received = 1;
}

void run_commands(int);

int main(int argc, char **argv){
    if (argc != 5 && argc != 6) {
        fprintf(stderr, "Usage: %s <client_id> <request_pipe_path> <response_pipe_path> <register_pipe_path> [.conf_file]\n", argv[0]);
        return 1;
    }

    //stdin by default
    int input_fd = STDIN_FILENO;
    unsigned int client_id;
    const char *req_pipe_path = argv[2];
    const char *resp_pipe_path = argv[3];
    const char *register_pipe_path = argv[4];

    if (argc == 6) {
        const char* dot = strrchr(argv[5], '.');
        if (dot == NULL || dot == argv[5] || strlen(dot) != 5 || strcmp(dot, ".conf") ||
            strlen(argv[5]) > MAX_PATH_SIZE) {
            fprintf(stderr, "The provided .conf file path is not valid. Path: %s\n", argv[5]);
            return 1;
        }

        input_fd = open(argv[5], O_RDONLY);
        if (input_fd == -1) {
            fprintf(stderr, "Failed to open input file. Path: %s\n", argv[5]);
            return 1;
        }
    }

    size_t parsed_long;
    if(parse_size_t_arg(argv[1], &parsed_long)) {
        fprintf(stderr, "client_id must be a number. Got: %s instead.\n", argv[1]);
        return 1;
    }
    client_id = (unsigned int) parsed_long;

    // ACRESCENTADO (Ex. 2): dizer ao sistema "quando chegar SIGUSR1, corre handle_sigusr1"
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));  //campos todos em 0
    sa.sa_handler = handle_sigusr1;         //chamada da função
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;        // SEM SA_RESTART: o read/sleep bloqueado é interrompido pelo sinal
    sigaction(SIGUSR1, &sa, NULL);
    
    if (cloudIst_connect(req_pipe_path, resp_pipe_path, register_pipe_path, client_id)) {
        return 1;
    }

    // ACRESCENTADO (guião, teste 3): mostrar o PID para podermos enviar o sinal
    fprintf(stderr, "C [%u] Ligação estabelecida: PID=%ld\n", client_id, (long) getpid());

    run_commands(input_fd);                         // já existia

    int ret = 0;                                    // já existia

    // ACRESCENTADO (Ex. 2): se o servidor nos avisou do timeout, escrevemos o erro
    if (timeout_received) {
        fprintf(stderr, "Error: the reservation exceeded its timeout and was terminated by the server.\n");
        ret = 1;
    }

    if (cloudIst_disconnect() != 0)
        ret = 1;
    
    if (close(input_fd) == -1) {
        perror("Error closing input file");
        return 1;
    }

    return ret;
}

void run_commands(int fd) {
    
    if (fd == STDIN_FILENO) {
            printf("Enter \"H\" to check available commands!\n\n");
            fflush(stdout);
        }

    while (1) {
        // ACRESCENTADO (Ex. 2): o servidor avisou-nos do timeout: deixamos de ler comandos
        if (timeout_received) {
            break;
        }

        if (fd == STDIN_FILENO) {
            printf("> ");
            fflush(stdout);
        }

        ParsedCommand cmd = {0};
        parse_cmd(fd, &cmd);

        if (cmd.type == EOC)
            break;
        
        if (cmd.type == CMD_INVALID)
            continue;

        if (send_command(&cmd)) {
           //EOC and CMD_INVALID should not be passed to send_command
           break;
        }
    }
}
