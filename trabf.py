from mpi4py import MPI
import sys

TAG_TASK = 1
TAG_RESULT = 2
TAG_STOP = 3

def soma_intervalo(inic, fim):
    return sum(range(inic, fim + 1))

comm = MPI.COMM_WORLD
rank = comm.Get_rank()
size = comm.Get_size()

if rank == 0:

    # Entrada via argumentos
    pedacos = int(sys.argv[1])
    valor = int(sys.argv[2])

    print(f"[mestre] Iniciando com pedacos={pedacos}, valor={valor}")
    print(f"[mestre] Número total de processos: {size}")

    parte = valor // pedacos
    vetinic = [0] * pedacos
    vetfim = [0] * pedacos

    # Divide os pedaços
    for i in range(pedacos):
        vetinic[i] = i * parte + 1
        vetfim[i] = (i + 1) * parte
        if i == pedacos - 1:
            vetfim[i] = valor

    print("\n[mestre] Tarefas geradas:")
    for i in range(pedacos):
        print(f"  Tarefa {i}: {vetinic[i]} até {vetfim[i]}")

    # Distribui tarefas iniciais
    foi = 0
    for escravo in range(1, size):
        if foi < pedacos:
            print(f"[mestre] Enviando tarefa {foi} -> escravo {escravo}")
            comm.send(vetinic[foi], dest=escravo, tag=TAG_TASK)
            comm.send(vetfim[foi], dest=escravo, tag=TAG_TASK)
            foi += 1

    somapar = 0
    status = MPI.Status()

    # Envia dinamicamente as próximas tarefas
    while foi < pedacos:
        somaesc = comm.recv(source=MPI.ANY_SOURCE, tag=TAG_RESULT, status=status)
        escravo_id = status.Get_source()

        print(f"[mestre] Recebeu soma {somaesc} <- escravo {escravo_id}")
        somapar += somaesc

        print(f"[mestre] Enviando tarefa {foi} -> escravo {escravo_id}")
        comm.send(vetinic[foi], dest=escravo_id, tag=TAG_TASK)
        comm.send(vetfim[foi], dest=escravo_id, tag=TAG_TASK)
        foi += 1

    # Recebe tarefas restantes
    for escravo in range(1, size):
        somaesc = comm.recv(source=escravo, tag=TAG_RESULT)
        print(f"[mestre] Recebeu soma FINAL {somaesc} <- escravo {escravo}")
        somapar += somaesc

    # Envia parada
    for escravo in range(1, size):
        print(f"[mestre] Enviando STOP para escravo {escravo}")
        comm.send(-1, dest=escravo, tag=TAG_STOP)

    print(f"\n[mestre] SOMATÓRIO TOTAL = {somapar}\n")

#escravo
else:
    terminou = False

    while not terminou:

        inic = comm.recv(source=0, tag=MPI.ANY_TAG)
        status = MPI.Status()
        tag = status.Get_tag()

        if tag == TAG_STOP or inic == -1:
            print(f"[escravo {rank}] RECEBEU STOP — encerrando.")
            terminou = True
            break

        fim = comm.recv(source=0, tag=TAG_TASK)

        print(f"[escravo {rank}] Recebi intervalo {inic} até {fim}")

        somaesc = soma_intervalo(inic, fim)
        print(f"[escravo {rank}] Enviando soma {somaesc}")

        comm.send(somaesc, dest=0, tag=TAG_RESULT)
