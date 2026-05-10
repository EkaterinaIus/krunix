/*
 * myshell.c — Командная оболочка, Вариант 5
 *
 * Параметры варианта (таблица 3.3):
 *   Реализация s0            : ПРОЦЕСС
 *   IPC1, IPC2               : PIPE (каналы)
 *   Серверов s1...           : ОДИН (s1, процесс)
 *   Перенаправление вывода   : >> (добавление в конец файла)
 *   Семафор POSIX управляет  : IPC1 И IPC2
 *
 * Архитектура (рис. 1 методички):
 *   main  — сервер ввода: читает stdin, разбирает строки по ';',
 *           ведёт историю, выполняет встроенные команды
 *   s0    — дочерний процесс: интерактивные команды (без &), fork/exec,
 *           ждёт завершения и посылает ack обратно
 *   s1    — дочерний процесс: фоновые команды (с &), fork/exec,
 *           stdout/stderr перенаправляет через >> в файл, не ждёт
 *
 * Каналы (IPC):
 *   pipe1 (IPC1) : main → s0,  защищён именованным семафором sem1
 *   pipeB (IPC2) : main → s1,  защищён именованным семафором sem2
 *   pipe_ack     : s0 → main,  синхронизация: "интерактивная команда завершена"
 *
 * Сборка:
 *   gcc -o myshell myshell.c -lpthread -lrt
 *
 * Примеры:
 *   myshell$ ls -la
 *   myshell$ sleep 5 &
 *   myshell$ ls >> output.txt &
 *   myshell$ echo hello; pwd; date
 *   myshell$ history
 *   myshell$ exit
 */

#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <fcntl.h>
#include <sys/wait.h>
#include <sys/types.h>
#include <semaphore.h>

/* ============================================================
 * Константы
 * ============================================================ */
#define MAX_CMD    1024          /* макс. длина одной команды       */
#define MAX_LINE   4096          /* макс. длина строки ввода        */
#define MAX_HIST   100           /* макс. кол-во записей истории    */
#define MAX_ARGS   64            /* макс. кол-во аргументов         */

#define SEM1_NAME  "/myshell_sem_ipc1"   /* семафор для IPC1        */
#define SEM2_NAME  "/myshell_sem_ipc2"   /* семафор для IPC2        */
#define BG_LOGFILE "myshell_bg.log"      /* файл вывода фон. команд */

/* ============================================================
 * Структура сообщения, передаваемого через pipe
 * ============================================================ */
typedef struct {
    char cmd[MAX_CMD];   /* строка команды без символа '&' на конце */
} Msg;

/* ============================================================
 * Глобальные переменные
 * ============================================================ */
static int    pipe1[2];    /* IPC1 : main → s0                     */
static int    pipeB[2];    /* IPC2 : main → s1                     */
static int    pipe_ack[2]; /* ack  : s0   → main                   */
static sem_t *sem1;        /* семафор защиты IPC1                  */
static sem_t *sem2;        /* семафор защиты IPC2                  */

/* История команд */
static char hist_buf[MAX_HIST][MAX_CMD];
static int  hist_cnt = 0;

/* ============================================================
 * Обработчик SIGCHLD — сборка зомби-процессов
 * Нужен в s1, чтобы завершённые фоновые дочерние процессы
 * не оставались зомби.
 * ============================================================ */
static void sigchld_handler(int sig)
{
    (void)sig;
    while (waitpid(-1, NULL, WNOHANG) > 0)
        ;
}

/* ============================================================
 * split_cmd — разбирает строку команды на argv[]
 *
 * Также извлекает имя файла после оператора >>.
 * Модифицирует строку str на месте (используется strtok).
 * Возвращает количество аргументов (argc).
 *
 * Примеры:
 *   "ls -la"          → argv=["ls","-la"],    outfile=""
 *   "ls >> out.txt"   → argv=["ls"],          outfile="out.txt"
 *   "cat >> /tmp/log" → argv=["cat"],         outfile="/tmp/log"
 * ============================================================ */
static int split_cmd(char *str, char **argv, char *outfile, size_t outsz)
{
    outfile[0] = '\0';

    /* Ищем оператор >> */
    char *rp = strstr(str, ">>");
    if (rp) {
        *rp = '\0';                    /* обрезаем команду до >>     */
        char *fn = rp + 2;
        while (*fn == ' ' || *fn == '\t') fn++;  /* пропуск пробелов */
        /* обрезаем хвостовые пробелы в имени файла */
        char *e = fn + strlen(fn) - 1;
        while (e > fn && (*e == ' ' || *e == '\t' || *e == '\r' || *e == '\n'))
            *e-- = '\0';
        strncpy(outfile, fn, outsz - 1);
        outfile[outsz - 1] = '\0';
    }

    /* Разбираем аргументы по пробелам и табуляциям */
    int argc = 0;
    char *tok = strtok(str, " \t\r\n");
    while (tok && argc < MAX_ARGS - 1) {
        argv[argc++] = tok;
        tok = strtok(NULL, " \t\r\n");
    }
    argv[argc] = NULL;
    return argc;
}

/* ============================================================
 * server_s0 — процесс для интерактивных команд (без &)
 *
 * Бесконечно читает сообщения из pipe1 (IPC1).
 * Для каждой команды: fork() → execvp() → waitpid().
 * После завершения посылает один байт-ack в pipe_ack.
 * Поддерживает >> перенаправление (если в команде есть >>).
 * ============================================================ */
static void server_s0(void)
{
    /* Закрываем концы каналов, которые не нужны s0 */
    close(pipe1[1]);         /* s0 только читает из IPC1            */
    close(pipeB[0]);         /* IPC2 не используется в s0           */
    close(pipeB[1]);
    close(pipe_ack[0]);      /* s0 только пишет в ack               */

    Msg m;
    while (read(pipe1[0], &m, sizeof(m)) == (ssize_t)sizeof(m)) {

        char buf[MAX_CMD];
        strncpy(buf, m.cmd, MAX_CMD - 1);
        buf[MAX_CMD - 1] = '\0';

        char *argv[MAX_ARGS];
        char  outfile[256];
        int   argc = split_cmd(buf, argv, outfile, sizeof(outfile));

        if (argc > 0) {
            pid_t pid = fork();
            if (pid == 0) {
                /* Дочерний процесс: если есть >>, перенаправляем stdout */
                if (outfile[0] != '\0') {
                    int fd = open(outfile, O_WRONLY | O_CREAT | O_APPEND, 0644);
                    if (fd >= 0) {
                        dup2(fd, STDOUT_FILENO);
                        close(fd);
                    } else {
                        perror(outfile);
                    }
                }
                execvp(argv[0], argv);
                fprintf(stderr, "myshell: %s: команда не найдена\n", argv[0]);
                exit(127);
            } else if (pid > 0) {
                /* Родитель (s0): ждём завершения — интерактивная команда */
                int status;
                waitpid(pid, &status, 0);
            } else {
                perror("s0: fork");
            }
        }

        /* Сигналим main: команда выполнена, можно продолжать */
        char ack = 1;
        (void)write(pipe_ack[1], &ack, 1);
    }

    /* EOF на pipe1 означает, что main закрыл свой конец → выход */
    close(pipe1[0]);
    close(pipe_ack[1]);
    exit(0);
}

/* ============================================================
 * server_s1 — процесс для фоновых команд (с &)
 *
 * Бесконечно читает сообщения из pipeB (IPC2).
 * Для каждой команды: fork() → dup2(>>) → execvp().
 * НЕ ждёт завершения дочернего процесса (фоновое выполнение).
 * SIGCHLD подбирает завершившихся детей, чтобы не было зомби.
 * Если >> не указан в команде — вывод идёт в BG_LOGFILE.
 * ============================================================ */
static void server_s1(void)
{
    /* Закрываем концы каналов, которые не нужны s1 */
    close(pipeB[1]);         /* s1 только читает из IPC2            */
    close(pipe1[0]);         /* IPC1 не используется в s1           */
    close(pipe1[1]);
    close(pipe_ack[0]);      /* ack не используется в s1            */
    close(pipe_ack[1]);

    /* Обработчик SIGCHLD: автоматически подбираем зомби */
    struct sigaction sa;
    sa.sa_handler = sigchld_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART | SA_NOCLDSTOP;
    sigaction(SIGCHLD, &sa, NULL);

    Msg m;
    while (read(pipeB[0], &m, sizeof(m)) == (ssize_t)sizeof(m)) {

        char buf[MAX_CMD];
        strncpy(buf, m.cmd, MAX_CMD - 1);
        buf[MAX_CMD - 1] = '\0';

        char *argv[MAX_ARGS];
        char  outfile[256];
        int   argc = split_cmd(buf, argv, outfile, sizeof(outfile));

        /* Если >> не был указан — используем файл по умолчанию */
        if (outfile[0] == '\0')
            strncpy(outfile, BG_LOGFILE, sizeof(outfile) - 1);

        if (argc == 0) continue;

        pid_t pid = fork();
        if (pid == 0) {
            /* Дочерний процесс: перенаправляем stdout и stderr в файл
             * через >> (O_APPEND — добавление в конец файла)          */
            int fd = open(outfile, O_WRONLY | O_CREAT | O_APPEND, 0644);
            if (fd < 0) {
                perror(outfile);
                exit(1);
            }
            dup2(fd, STDOUT_FILENO);
            dup2(fd, STDERR_FILENO);
            close(fd);
            execvp(argv[0], argv);
            perror(argv[0]);
            exit(127);
        } else if (pid < 0) {
            perror("s1: fork");
        }
        /* Родитель (s1) НЕ ждёт — команда выполняется в фоне.
         * SIGCHLD подберёт дочерний процесс, когда он завершится. */
    }

    close(pipeB[0]);
    exit(0);
}

/* ============================================================
 * История команд
 * ============================================================ */
static void hist_add(const char *line)
{
    if (hist_cnt < MAX_HIST) {
        strncpy(hist_buf[hist_cnt++], line, MAX_CMD - 1);
    } else {
        /* Кольцевой буфер: сдвигаем влево, добавляем в конец */
        memmove(hist_buf[0], hist_buf[1], (MAX_HIST - 1) * sizeof(hist_buf[0]));
        strncpy(hist_buf[MAX_HIST - 1], line, MAX_CMD - 1);
    }
}

static void hist_show(void)
{
    for (int i = 0; i < hist_cnt; i++)
        printf("%4d  %s\n", i + 1, hist_buf[i]);
}

/* ============================================================
 * send_s0 — отправить команду серверу s0 и дождаться завершения
 *
 * Семафор sem1 защищает pipe1 (IPC1) от одновременной записи.
 * После записи main блокируется на чтении pipe_ack до получения
 * подтверждения от s0 о завершении команды.
 * ============================================================ */
static void send_s0(const char *cmd)
{
    Msg m;
    memset(&m, 0, sizeof(m));
    strncpy(m.cmd, cmd, MAX_CMD - 1);

    sem_wait(sem1);                                   /* захват IPC1  */
    if (write(pipe1[1], &m, sizeof(m)) != (ssize_t)sizeof(m))
        perror("write IPC1");
    sem_post(sem1);                                   /* освобождение */

    /* Блокируемся до получения ack от s0 */
    char ack;
    (void)read(pipe_ack[0], &ack, 1);
}

/* ============================================================
 * send_s1 — отправить команду серверу s1 (без ожидания)
 *
 * Семафор sem2 защищает pipeB (IPC2) от одновременной записи.
 * ============================================================ */
static void send_s1(const char *cmd)
{
    Msg m;
    memset(&m, 0, sizeof(m));
    strncpy(m.cmd, cmd, MAX_CMD - 1);

    sem_wait(sem2);                                   /* захват IPC2  */
    if (write(pipeB[1], &m, sizeof(m)) != (ssize_t)sizeof(m))
        perror("write IPC2");
    sem_post(sem2);                                   /* освобождение */
    /* Фоновая команда: main не ждёт её завершения */
}

/* ============================================================
 * Вспомогательные функции
 * ============================================================ */

/* Обрезка пробелов слева и справа (возвращает указатель в ту же строку) */
static char *strtrim(char *s)
{
    while (*s == ' ' || *s == '\t') s++;
    if (*s == '\0') return s;
    char *e = s + strlen(s) - 1;
    while (e > s && (*e == ' ' || *e == '\t' || *e == '\n' || *e == '\r'))
        *e-- = '\0';
    return s;
}

/* Завершение работы: закрытие ресурсов, ожидание серверных процессов */
static void do_cleanup(pid_t s0, pid_t s1)
{
    /* Закрываем пишущие концы — серверы получат EOF и завершатся */
    close(pipe1[1]);
    close(pipeB[1]);
    close(pipe_ack[0]);

    /* Удаляем именованные семафоры */
    sem_close(sem1);
    sem_close(sem2);
    sem_unlink(SEM1_NAME);
    sem_unlink(SEM2_NAME);

    /* Ждём завершения серверных процессов */
    waitpid(s0, NULL, 0);
    waitpid(s1, NULL, 0);
}

/* ============================================================
 * main — главный процесс (сервер ввода + история + диспетчер)
 * ============================================================ */
int main(void)
{
    /* ---- Создаём три канала ---------------------------------- */
    if (pipe(pipe1) < 0) { perror("pipe IPC1"); return 1; }
    if (pipe(pipeB) < 0) { perror("pipe IPC2"); return 1; }
    if (pipe(pipe_ack) < 0) { perror("pipe ack"); return 1; }

    /* ---- Создаём именованные POSIX-семафоры для IPC1 и IPC2 - */
    /* Удаляем остатки предыдущего запуска (если есть) */
    sem_unlink(SEM1_NAME);
    sem_unlink(SEM2_NAME);
    sem1 = sem_open(SEM1_NAME, O_CREAT | O_EXCL, 0600, 1);
    sem2 = sem_open(SEM2_NAME, O_CREAT | O_EXCL, 0600, 1);
    if (sem1 == SEM_FAILED || sem2 == SEM_FAILED) {
        perror("sem_open");
        return 1;
    }

    /* ---- Запускаем сервер s0 (интерактивные команды) --------- */
    pid_t pid_s0 = fork();
    if (pid_s0 < 0)  { perror("fork s0"); return 1; }
    if (pid_s0 == 0) server_s0();   /* дочерний процесс — уходит в server_s0 */

    /* ---- Запускаем сервер s1 (фоновые команды) --------------- */
    pid_t pid_s1 = fork();
    if (pid_s1 < 0)  { perror("fork s1"); return 1; }
    if (pid_s1 == 0) server_s1();   /* дочерний процесс — уходит в server_s1 */

    /* ---- Главный процесс: закрываем ненужные концы каналов --- */
    close(pipe1[0]);     /* main только пишет в IPC1              */
    close(pipeB[0]);     /* main только пишет в IPC2              */
    close(pipe_ack[1]);  /* main только читает ack от s0          */

    /* ---- Главный цикл ввода команд --------------------------- */
    char line[MAX_LINE];

    printf("myshell — Вариант 5\n");
    printf("IPC: pipe | Семафоры: IPC1+IPC2 | Перенаправление: >> | s0,s1: процессы\n");
    printf("Встроенные команды: exit, history, help\n\n");

    for (;;) {
        printf("myshell$ ");
        fflush(stdout);

        if (!fgets(line, sizeof(line), stdin)) {
            /* EOF (Ctrl+D) — завершаем работу */
            break;
        }

        /* Получаем указатель на строку без leading/trailing пробелов */
        char *raw = strtrim(line);
        if (raw[0] == '\0') continue;

        /* Добавляем всю введённую строку в историю */
        hist_add(raw);

        /* Копируем в рабочий буфер (strtok_r изменяет строку) */
        char lbuf[MAX_LINE];
        strncpy(lbuf, raw, MAX_LINE - 1);
        lbuf[MAX_LINE - 1] = '\0';

        /* ---- Разбиваем строку по разделителю ';' ------------ */
        char *sp;
        char *seg = strtok_r(lbuf, ";", &sp);

        while (seg) {
            char *cmd = strtrim(seg);
            seg = strtok_r(NULL, ";", &sp);   /* берём следующий сегмент */

            if (cmd[0] == '\0') continue;

            /* ---- Встроенные команды (без fork/exec) ---------- */

            if (strcmp(cmd, "exit") == 0) {
                printf("Выход из myshell.\n");
                do_cleanup(pid_s0, pid_s1);
                return 0;
            }

            if (strcmp(cmd, "history") == 0) {
                hist_show();
                continue;
            }

            if (strcmp(cmd, "help") == 0) {
                printf("Встроенные команды:\n"
                       "  exit     — выход из оболочки\n"
                       "  history  — показать историю команд\n"
                       "  help     — показать эту справку\n"
                       "\nВнешние команды:\n"
                       "  cmd args          — интерактивная (оболочка ждёт)\n"
                       "  cmd args &        — фоновая (вывод → " BG_LOGFILE ")\n"
                       "  cmd >> file &     — фоновая с перенаправлением >>\n");
                continue;
            }

            /* ---- Определяем: фоновая (с &) или интерактивная ---------- */

            /* Копируем команду для модификации (определение &) */
            char cbuf[MAX_CMD];
            strncpy(cbuf, cmd, MAX_CMD - 1);
            cbuf[MAX_CMD - 1] = '\0';

            /* Ищем последний не-пробельный символ */
            char *tail = cbuf + strlen(cbuf) - 1;
            while (tail > cbuf && (*tail == ' ' || *tail == '\t')) tail--;

            int is_bg = (*tail == '&');
            if (is_bg) {
                /* Удаляем '&' и пробелы перед ним */
                *tail = '\0';
                while (tail > cbuf && (*(tail - 1) == ' ' || *(tail - 1) == '\t'))
                    *--tail = '\0';
            }

            if (cbuf[0] == '\0') continue;   /* была только '&' */

            /* ---- Диспетчеризация ----------------------------- */
            if (is_bg) {
                /* Фоновая команда → сервер s1 */
                printf("[фон] %s\n", cbuf);
                fflush(stdout);
                send_s1(cbuf);
            } else {
                /* Интерактивная команда → сервер s0 (ждём завершения) */
                send_s0(cbuf);
            }
        }
    }

    printf("\n");
    do_cleanup(pid_s0, pid_s1);
    return 0;
}
