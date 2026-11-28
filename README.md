# Sistema Distribuído de Agendamento de Monitorias (FCCPD — Parte 2)

Evolução distribuída do sistema de **Agendamento de Monitorias Acadêmicas** da Parte 1 ([GMiranda21ML/projeto-fccpd](https://github.com/GMiranda21ML/projeto-fccpd)), construído em **Java 21 + Spring Boot 3.5.6**, **PostgreSQL**, **AMQP 0-9-1 (RabbitMQ / Apache Qpid Broker-J)** e **API Gateway**.

Na Parte 1, o sistema rodava em um único processo com repositórios em memória (`ConcurrentHashMap`) e exclusão mútua local (`ReentrantLock`). Na **Parte 2**, o sistema opera ponta a ponta como **nós/processos separados**, com comunicação assíncrona durável, paralelismo CPU-bound com ganho comprovado, consistência forte no núcleo transacional, consistência eventual nos serviços derivados e tolerância a falhas validada ao vivo.

---

## 1. Arquitetura Distribuída

### Diagrama da Arquitetura

```mermaid
flowchart LR
    Client["Cliente / Dashboard Web / Scripts"] -->|"HTTP :8080"| GW["api-gateway (:8080)<br/>Round-Robin + Healthcheck + Failover"]

    GW -->|"HTTP (Failover)"| AG1["agendamento-1 (:8081)<br/>Spring Boot + JPA + Outbox"]
    GW -->|"HTTP (Failover)"| AG2["agendamento-2 (:8082)<br/>Spring Boot + JPA + Outbox"]
    GW -->|"HTTP"| NOTIF["notificacao-service (:8083)<br/>Consumidor AMQP + Retry + DLQ"]
    GW -->|"HTTP"| ANALYTICS["analytics-service (:8084)<br/>Consumidor AMQP + Motor Paralelo"]

    AG1 -->|"SQL ACID + SKIP LOCKED"| PG[("PostgreSQL (:5432 / :5433)<br/>monitores, slots, agendamentos,<br/>outbox_eventos, notificacoes, analytics")]
    AG2 -->|"SQL ACID + SKIP LOCKED"| PG
    NOTIF -->|"SQL (Idempotência + Histórico)"| PG
    ANALYTICS -->|"SQL (Read Model + Execuções)"| PG

    AG1 -.->|"Outbox Relay (AMQP Persistente)"| MQ(("Broker AMQP 0-9-1 (:5672)<br/>TopicExchange: monitoria.eventos<br/>DirectExchange: monitoria.dlx"))
    AG2 -.->|"Outbox Relay (AMQP Persistente)"| MQ

    MQ -->|"Fila durável: monitoria.notificacoes.queue<br/>(Manual ACK)"| NOTIF
    MQ -->|"Fila durável: monitoria.analytics.queue<br/>(Manual ACK)"| ANALYTICS
    NOTIF -.->|"Após 3 retries -> monitoria.notificacoes.dlq"| MQ
```

### Justificativa da Separação de Serviços

| Serviço / Nó | Porta(s) | Responsabilidade Principal | Por que existe separado |
| :--- | :--- | :--- | :--- |
| **`api-gateway`** | `8080` | Ponto único de entrada HTTP, roteamento por domínio, balanceamento **Round-Robin**, **healthcheck ativo** (`/actuator/health/liveness`) e **failover/retry** automático. Também serve o dashboard em `/`. | Desacopla clientes da topologia interna e permite que múltiplas réplicas do `agendamento-service` operem atrás de um único endereço, absorvendo quedas sem erro para o cliente. |
| **`agendamento-service`** (2 réplicas: `agendamento-1`, `agendamento-2`) | `8081`, `8082` | Núcleo transacional: cadastro de monitores e slots, reserva e cancelamento com **consistência forte**, e gravação atômica na tabela `outbox_eventos`. | É o domínio crítico de escrita e o ponto de maior contenção de entrada; rodar em **duas instâncias independentes** garante alta disponibilidade e prova na prática que a proteção contra *double booking* não depende de `ReentrantLock` em memória. |
| **`notificacao-service`** | `8083` | Consumidor assíncrono de eventos (`agendamento.confirmado` / `agendamento.cancelado`), geração de notificações idempotentes, **retry exponencial**, **DLQ** e reprocessamento. | Envio de notificações envolve latência externa e falhas transitórias; isolá-lo impede que lentidão ou queda de notificações trave ou derrube o fluxo principal de reserva de horários. |
| **`analytics-service`** | `8084` | **Read Model eventualmente consistente** (estatísticas por disciplina via AMQP) + **Motor Paralelo CPU-bound** (`OtimizacaoGradeEngine`) para otimização de grade e assinatura SHA-256. | Consultas agregadas e cálculos pesados de otimização não devem competir por CPU nem por threads HTTP com o caminho crítico transacional de agendamento. |
| **Broker AMQP** (`rabbitmq` no Docker / `local-amqp-broker` nativo) | `5672` (`15672` UI Docker) | Roteamento fan-out via `TopicExchange` (`monitoria.eventos`), filas duráveis em disco e Dead Letter Exchange (`monitoria.dlx`). | Garante entrega assíncrona desacoplada mesmo quando consumidores estão lentos ou temporariamente fora do ar. |
| **PostgreSQL** | `5432` (Docker) / `5433` (Nativo) | Persistência ACID, locks condicionais por linha, índice único parcial `uq_agendamento_slot_ativo`, `outbox_eventos` e tabelas de idempotência (`eventos_processados`). | Centraliza a verdade transacional forte do agendamento e permite coordenar múltiplas réplicas stateless de API com segurança. |

---

## 2. Comunicação Assíncrona (Sem Perda de Mensagens)

A comunicação entre o núcleo transacional e os serviços derivados usa o protocolo **AMQP 0-9-1** com topologia declarada em `common-events/src/main/java/br/com/cem/fccpd/monitoria/events/AmqpConstants.java`:

- **Exchange principal**: `monitoria.eventos` (`TopicExchange`, `durable = true`).
- **Filas duráveis independentes (fan-out)**:
  - `monitoria.notificacoes.queue` (`durable = true`, binding `agendamento.#`)
  - `monitoria.analytics.queue` (`durable = true`, binding `agendamento.#`)
- **Dead Letter Exchange e DLQ**: `monitoria.dlx` → `monitoria.notificacoes.dlq` (`durable = true`).

### Garantias contra perda de mensagens
1. **Transactional Outbox + `SKIP LOCKED` (`agendamento-service/.../OutboxRelayService.java`)**: o evento `AgendamentoEvento` é gravado na tabela `outbox_eventos` **dentro da mesma transação ACID** da reserva/cancelamento. O relay lê lotes pendentes com `SELECT ... FOR UPDATE SKIP LOCKED` (impedindo envio duplicado entre `agendamento-1` e `agendamento-2`), publica com `MessageDeliveryMode.PERSISTENT` e confirmação do broker (`tx.select/tx.commit` AMQP no modo local; `publisher-confirm-type: correlated` no perfil `docker` com RabbitMQ), só marcando `publicado = TRUE` após confirmação.
2. **ACK Manual pós-commit (`NotificacaoConsumer.java`, `AnalyticsConsumer.java`)**: ambos os consumidores usam `AcknowledgeMode.MANUAL` (`prefetch = 10` / `20`) e só chamam `channel.basicAck(deliveryTag, false)` **depois** que a transação no PostgreSQL confirma a escrita da notificação/estatística e da chave de idempotência. Se o consumidor cair no meio do processamento, a mensagem permanece *unacked* no broker e é reentregue automaticamente ao voltar.
3. **Idempotência (`eventos_processados`)**: chave primária composta `(event_id, consumidor)` garante entrega *at-least-once* com efeito *effectively-once* mesmo em reentregas ou reprocessamentos.
4. **Retry exponencial + DLQ (`NotificacaoConsumer.java`)**: falhas disparam 3 tentativas com backoff (`200 ms`, `500 ms`, `1000 ms`). Persistindo o erro, o evento é encapsulado em `DeadLetterEvento`, publicado na `monitoria.notificacoes.dlq`, persistido em `notificacoes_dlq` e pode ser reprocessado via `POST /api/notificacoes/dlq/reprocessar`.

---

## 3. Paralelismo com Ganho Real

### Onde está o trecho paralelo
O cálculo pesado real está implementado em `analytics-service/src/main/java/br/com/cem/fccpd/monitoria/analytics/service/OtimizacaoGradeEngine.java` (exposto via `POST /api/analytics/otimizacao/executar` e `POST /api/analytics/otimizacao/comparar`).

### O que a tarefa executa (100% CPU-bound, sem `Thread.sleep`)
Dado um lote determinístico (controlado por `seed`) de **`8.000` alunos** e **`400` slots** distribuídos em 12 disciplinas:
1. **Fase 1 — Paralelizável (`executarEmParalelo`)**: particiona os alunos em chunks contíguos sem locks nem estado mutável compartilhado entre threads (`ExecutorService` fixo com `p` threads). Para cada aluno:
   - Avalia a afinidade multi-critério contra todos os `400` slots (`8.000 × 400 = 3.200.000` avaliações combinando prioridade da disciplina, janela horária por bitmask sem sobreposição, nível e avaliação do monitor), selecionando os **Top-3 slots ótimos**.
   - Assina um **comprovante criptográfico determinístico** executando uma cadeia iterativa de **`800` rodadas de SHA-256** por aluno (`6.400.000` hashes SHA-256 no total), usando uma instância `MessageDigest` dedicada por worker thread.
2. **Fase 2 — Redução Serial (Fração Serial da Lei de Amdahl)**: consolida os `8.000` resultados em ordem canônica de `alunoId`, agrega a demanda por disciplina, calcula o score médio global e gera o **checksum SHA-256 global**.

### Garantia de corretude
- Validada automaticamente pelo teste unitário `OtimizacaoGradeEngineTest` e em todas as rodadas do benchmark: o checksum global `71b0b75a375405261d0763e64f44010192bd9307b9570c28434aeca2a8abcd9e` foi **bit-a-bit idêntico** de 1 a 16 threads.

---

## 4. Avaliação de Desempenho (Benchmarks)

### Metodologia e Ambiente
- **Hardware**: AMD Ryzen 5 2600 (**6 núcleos físicos / 12 threads lógicas**), 16 GB RAM, Windows.
- **Software**: OpenJDK 21.0.8 (Zulu 21), Spring Boot 3.5.6, PostgreSQL 18 (porta `5433`), Broker AMQP 0-9-1 (`local-amqp-broker` com Derby Store, porta `5672`).
- **Script automatizado**: [`scripts/benchmark.py`](scripts/benchmark.py), com saída bruta salva em [`docs/benchmark_results.json`](docs/benchmark_results.json).
  - **Experimento 1 (Paralelismo)**: `totalAlunos = 8000`, `totalSlots = 400`, `iteracoesHash = 800`, `seed = 42`. Aquecimento JIT prévio (1 execução com 6 threads e 1 com 1 thread) + **5 repetições** por nível de threads (`1, 2, 4, 6, 8, 12, 16`). Métricas: tempo total, tempo fase paralela/serial, desvio padrão, Speedup $S(p) = T_1 / T_p$, Eficiência $E(p) = S(p)/p$ e throughput (alunos/s).
  - **Experimento 2 (Carga HTTP Distribuída)**: aquecimento + **3 repetições** de 100 requisições em slots distintos para concorrência `10, 25, 50, 100` comparando **1 réplica direta (`:8081`)** vs **API Gateway + 2 réplicas Round-Robin (`:8080`)**, além de **3 repetições** de contenção no mesmo slot (*hot-slot*) com 100 threads simultâneas. Métricas: throughput (req/s) e latências `p50`, `p95`, `p99`.

### Resultados — Experimento 1: Paralelismo Sequencial × Paralelo

| Threads ($p$) | Modo | Média (ms) | Mediana (ms) | Desvio Padrão (ms) | Fase Paralela (ms) | Fase Serial (ms) | Throughput (alunos/s) | Speedup $S(p)$ | Eficiência $E(p)$ |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1** | `SEQUENCIAL` | 894,72 | 891,11 | 27,64 | 891,95 | 2,21 | 8.948,16 | **1,00×** | 100,00% |
| **2** | `PARALELO` | 507,21 | 506,13 | 13,52 | 505,49 | 1,25 | 15.781,57 | **1,76×** | 88,20% |
| **4** | `PARALELO` | 279,87 | 266,42 | 23,05 | 277,58 | 1,76 | 28.735,83 | **3,20×** | 79,92% |
| **6** | `PARALELO` | 207,64 | 203,04 | 8,11 | 206,13 | 1,08 | 38.575,11 | **4,31×** | 71,82% |
| **8** | `PARALELO` | 209,53 | 201,86 | 28,36 | 208,17 | 0,82 | 38.697,67 | **4,27×** | 53,38% |
| **12** | `PARALELO` | 225,14 | 227,25 | 3,88 | 223,59 | 1,15 | 35.542,58 | **3,97×** | 33,12% |
| **16** | `PARALELO` | 192,24 | 193,16 | 16,67 | 190,92 | 0,99 | 41.861,44 | **4,65×** | 29,09% |

![Gráfico de Benchmark de Paralelismo](docs/charts/benchmark_paralelismo.png)

**Interpretação (por que ganhou e onde parou de crescer)**:
- **Ganho expressivo até 6 threads (`4,31×`, 71,82% de eficiência)**: o particionamento estático por chunks elimina disputa por locks e falsos compartilhamentos, permitindo que os **6 núcleos físicos** do Ryzen 5 2600 executem os loops de afinidade e SHA-256 em paralelo quase linear.
- **Platô a partir de 6 threads (`~4,0×` a `4,65×`)**: acima de 6 threads entra o **SMT** (threads lógicas 7–12 compartilhando as mesmas unidades de execução ALU/SHA e caches L1/L2 dos 6 núcleos físicos), além da fração serial de preparação/redução (Lei de Amdahl), do escalonamento de threads na JVM e da concorrência com as demais JVMs/PostgreSQL no mesmo host. A eficiência cai de 71,82% (6 threads) para 29,09% (16 threads).
- **Por que 16 threads aparece com o maior speedup (`4,65×`)**: a diferença para 6 threads (`4,31×`) é de ~15 ms e fica na mesma ordem do desvio padrão das medições (até `28 ms` com 8 threads). Ou seja, de 6 a 16 threads o ganho oscila dentro do ruído: mais threads não trazem ganho real, e a eficiência por thread despenca.

### Resultados — Experimento 2: Carga HTTP Distribuída (1 vs 2 Réplicas + Contenção)

| Cenário | Concorrência | Throughput Médio (req/s) | Latência p50 (ms) | Latência p95 (ms) | Latência p99 (ms) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **1 Réplica Direta (`:8081`)** | 10 | 70,39 | 109,59 | 254,63 | 316,84 |
| **1 Réplica Direta (`:8081`)** | 25 | 77,78 | 107,21 | 474,54 | 512,76 |
| **1 Réplica Direta (`:8081`)** | 50 | 89,26 | 129,43 | 238,68 | 340,28 |
| **1 Réplica Direta (`:8081`)** | 100 | 144,32 | 125,70 | 277,26 | 319,23 |
| **Gateway + 2 Réplicas (`:8080`)** | 10 | 59,54 | 128,90 | 253,43 | 444,58 |
| **Gateway + 2 Réplicas (`:8080`)** | 25 | 67,01 | 131,02 | 305,07 | 346,50 |
| **Gateway + 2 Réplicas (`:8080`)** | 50 | 85,84 | 119,86 | 286,88 | 318,07 |
| **Gateway + 2 Réplicas (`:8080`)** | 100 | 102,41 | 141,69 | 274,60 | 314,82 |
| **Hot-Slot Contention (mesmo slot)** | 100 | 122,29 | 331,00 | 639,88 | 663,25 |

![Gráfico de Benchmark HTTP Distribuído](docs/charts/benchmark_http_carga.png)

**Interpretação e Gargalos**:
- **Onde está o gargalo de escrita**: embora o sistema possua 2 réplicas stateless (`agendamento-1` e `agendamento-2`), com 100 clientes concorrentes o Gateway + 2 réplicas atingiu **102,41 req/s** contra **144,32 req/s** da chamada direta a 1 réplica. Isso evidencia dois fatores arquiteturais reais: (1) o **salto extra de rede/proxy** no `api-gateway` adiciona overhead por requisição; e (2) o **gargalo principal de escrita ACID é o PostgreSQL único** (`fsync` de WAL por transação para `slots` + `agendamentos` + `outbox_eventos`), além da disputa de CPU entre todas as JVMs na mesma máquina. Logo, a segunda réplica traz **alta disponibilidade e failover transparente** (provado no Cenário 1 de falhas), mas escalar vazão de escrita além desse teto exigiria particionamento/sharding do banco.
- **Hot-Slot Contention (100 threads no mesmo slot)**: o `p95` sobe para `639,88 ms` porque as 100 transações disputam o lock de linha do PostgreSQL no mesmo registro `slots.id` — porém o banco serializa a atualização atômica com **100% de corretude** (1 sucesso, 99 conflitos) e ainda mantém `122,29 req/s`.

---

## 5. Modelo de Consistência

O sistema adota um **modelo híbrido justificado por domínio**:

1. **Consistência Forte (Linearizável por Slot) no Núcleo Transacional (`agendamento-service` + PostgreSQL)**:
   - **Por que**: dois alunos jamais podem reservar o mesmo horário (*double booking* é inaceitável). Como existem 2 réplicas independentes (`agendamento-1` e `agendamento-2`), um `ReentrantLock` em memória (como na Parte 1) não funcionaria mais.
   - **Mecanismo**: `UPDATE` atômico condicional no PostgreSQL (`SlotRepository.atualizarStatusSeAtual` — `WHERE id = :slotId AND status = 'DISPONIVEL'`) combinado com o índice único parcial `uq_agendamento_slot_ativo ON agendamentos (slot_id) WHERE status = 'CONFIRMADO'` e transação ACID incluindo a tabela `outbox_eventos`.
2. **Consistência Eventual nos Serviços Derivados (`notificacao-service` e `analytics-service`)**:
   - **Por que**: notificações e painéis agregados por disciplina toleram atraso de milissegundos/segundos em troca de desacoplamento e resiliência quando um consumidor está lento ou reiniciando.

### Prova Prática de Conflito Distribuído (`scripts/test_consistencia.py`)
Foram disparadas **100 requisições simultâneas** (sincronizadas por `threading.Barrier`) para o **mesmo slot** passando pelo `api-gateway`, balanceadas em Round-Robin entre as duas réplicas. Log completo em [`docs/logs/teste_consistencia.log`](docs/logs/teste_consistencia.log):

```text
[2026-11-28 14:18:32.699] Total de requisições simultâneas : 100
[2026-11-28 14:18:32.699] 201 Created (sucesso)            : 1
[2026-11-28 14:18:32.699] 409 Conflict (rejeitado)         : 99
[2026-11-28 14:18:32.699] Outros status                    : 0
[2026-11-28 14:18:32.699] Distribuição entre réplicas      : {'agendamento-1': 50, 'agendamento-2': 50}
[2026-11-28 14:18:32.699] Vencedor único: alunoId=10007, atendido por agendamento-1
[2026-11-28 14:18:34.804] Verificação pós-evento: 1 agendamento ativo (id=3) e 1 notificação gerada (id=4).
```

---

## 6. Tolerância a Falhas (Testes Reais com Derrubada de Serviços)

O script [`scripts/test_tolerancia_falhas.py`](scripts/test_tolerancia_falhas.py) injeta **3 falhas reais** com encerramento abrupto de processos (`taskkill /F`) e grava a auditoria completa em [`docs/logs/teste_tolerancia_falhas.log`](docs/logs/teste_tolerancia_falhas.log):

1. **Cenário 1 — Queda abrupta de réplica (`agendamento-1`) + Failover no Gateway**:
   - Durante 30 agendamentos consecutivos, `agendamento-1` foi encerrado à força após a 8ª requisição.
   - O `api-gateway` detectou a falha na requisição #9 (`ConnectException`), redirecionou imediatamente para `agendamento-2` (`X-Gateway-Failover=true`), marcou `agendamento-1` como `DOWN` e atendeu **30/30 requisições com HTTP 201 (0 erros)**. Após reiniciar `agendamento-1`, o healthcheck automático recuperou o status para `UP`.
2. **Cenário 2 — Queda abrupta do consumidor (`notificacao-service`) + Fila Durável**:
   - Com `notificacao-service` derrubado, foram feitos 15 novos agendamentos — todos responderam **HTTP 201** normalmente (desacoplamento total).
   - Ao religar `notificacao-service`, todas as **15 mensagens persistidas** na fila durável foram drenadas e confirmadas (`34 → 49` notificações), sem nenhuma perda nem duplicação.
3. **Cenário 3 — Falha Permanente + Retry Exponencial + DLQ + Reprocessamento**:
   - Com `modo=PERMANENTE` ativo no consumidor, o evento sofreu **3 tentativas com backoff** (`200ms`, `500ms`, `1000ms`), foi enviado para `monitoria.notificacoes.dlq` e, após desligar a falha e chamar `POST /api/notificacoes/dlq/reprocessar`, foi entregue com sucesso.

Trecho real dos logs capturados durante o teste:

```text
[api-gateway.out.log]
  2026-11-28T14:18:36.425-03:00  WARN 11944 --- [api-gateway] [cat-handler-241] b.c.c.f.m.g.GatewayProxyController       : [GATEWAY-FAILOVER] Falha ao chamar http://127.0.0.1:8081 (/slots/12/agendar): ConnectException: null -> redirecionando para próxima réplica
  2026-11-28T14:18:52.270-03:00  INFO 11944 --- [api-gateway] [   scheduling-1] b.c.c.f.m.g.UpstreamHealthRegistry       : [HEALTH] Réplica recuperada e marcada como UP: http://127.0.0.1:8081

[notificacao-service.out.log]
  2026-11-28T14:19:11.925-03:00  WARN 23336 --- [notificacao-service] [ntContainer#0-1] b.c.c.f.m.n.service.NotificacaoConsumer  : [RETRY 1/3] Falha ao processar notificação eventId=b9edac0b-c52d-4662-bddb-4222a98f495f: Falha PERMANENTE simulada no serviço de notificação.
  2026-11-28T14:19:12.127-03:00  WARN 23336 --- [notificacao-service] [ntContainer#0-1] b.c.c.f.m.n.service.NotificacaoConsumer  : [RETRY 2/3] Falha ao processar notificação eventId=b9edac0b-c52d-4662-bddb-4222a98f495f: Falha PERMANENTE simulada no serviço de notificação.
  2026-11-28T14:19:12.628-03:00  WARN 23336 --- [notificacao-service] [ntContainer#0-1] b.c.c.f.m.n.service.NotificacaoConsumer  : [RETRY 3/3] Falha ao processar notificação eventId=b9edac0b-c52d-4662-bddb-4222a98f495f: Falha PERMANENTE simulada no serviço de notificação.
  2026-11-28T14:19:12.658-03:00 ERROR 23336 --- [notificacao-service] [ntContainer#0-1] b.c.c.f.m.n.service.NotificacaoConsumer  : [DLQ] Evento enviado para monitoria.notificacoes.dlq após 3 tentativas: eventId=b9edac0b-c52d-4662-bddb-4222a98f495f, motivo=Falha PERMANENTE simulada no serviço de notificação.
  2026-11-28T14:19:12.797-03:00  INFO 23336 --- [notificacao-service] [mcat-handler-13] b.c.c.f.m.n.c.NotificacaoController      : [DLQ-REPROCESS] Evento republicado da DLQ: eventId=b9edac0b-c52d-4662-bddb-4222a98f495f
  2026-11-28T14:19:12.831-03:00  INFO 23336 --- [notificacao-service] [ntContainer#0-1] b.c.c.f.m.n.service.NotificacaoConsumer  : [NOTIFICACAO] ACK enviado: eventId=b9edac0b-c52d-4662-bddb-4222a98f495f, agendamentoId=49, alunoId=999999, tentativa=1
```

---

## 7. Como Executar o Sistema

### Opção A (principal) — Modo Nativo Windows (sem Docker, Java 21 + PostgreSQL 18 + Broker AMQP local)
Todos os logs, testes e benchmarks deste relatório foram gerados neste modo.

**Pré-requisitos:**
- Windows 10/11 com PowerShell (se o script for bloqueado: `Set-ExecutionPolicy -Scope Process Bypass`)
- Java 21 no `PATH` (o Maven é baixado pelo `mvnw`)
- PostgreSQL 18 instalado em `C:\Program Files\PostgreSQL\18` (outro caminho: ajuste a variável `$PgBin` no início de `scripts/start-local.ps1` e `scripts/stop-local.ps1`). O script cria um cluster isolado na porta `5433`, sem mexer na instalação existente.
- Python 3 com `pip install requests matplotlib` (para os testes e o benchmark)

```powershell
# 1. Compilar e subir todos os 6 processos + PostgreSQL isolado na porta 5433
.\scripts\start-local.ps1 -CleanData

# 2. Acessar o painel web no navegador
# http://127.0.0.1:8080

# 3. Rodar as baterias automatizadas (em outro terminal, com o sistema no ar)
python .\scripts\test_e2e.py
python .\scripts\test_consistencia.py
python .\scripts\test_tolerancia_falhas.py
python .\scripts\benchmark.py

# 4. Encerrar todos os serviços e o PostgreSQL isolado
.\scripts\stop-local.ps1
```

### Opção B — Docker Compose (alternativa, não validada nesta entrega)
O `docker-compose.yml` sobe a mesma topologia com RabbitMQ 3.13 + PostgreSQL 16. O ambiente de desenvolvimento da equipe não tinha Docker Desktop, então esse caminho não foi executado de ponta a ponta; ele fica como alternativa para outros sistemas operacionais.
```bash
docker compose up --build
```
- **Dashboard & API Gateway**: `http://localhost:8080`
- **RabbitMQ Management UI**: `http://localhost:15672` (usuário `guest` / senha `guest`)
- Para derrubar e religar um serviço: `docker kill monitoria-agendamento-1` / `docker start monitoria-agendamento-1`

### Roteiro de demonstração no painel
Com o sistema no ar, abra `http://127.0.0.1:8080`. A aba **Roteiro da demonstração** tem uma etapa por requisito, cada uma com botão de execução, evidências ao vivo e veredito:

| Etapa | O que executa |
| :--- | :--- |
| 0. Preparar | Checa os 6 processos e cria monitores e slots de teste |
| 1. Arquitetura | Topologia ao vivo + 20 requisições divididas entre as réplicas |
| 2. Assíncrona | Rastreia um evento (HTTP → outbox → notificação → analytics), consumidor lento e retry transiente |
| 3. Paralelismo | Mede o speedup de 1 a 12 threads no `OtimizacaoGradeEngine` e valida o checksum |
| 4. Desempenho | Rajadas de 50 reservas (2 repetições, ajustável) com concorrência 10/50/100 + hot-slot, com p50/p95/p99; o benchmark completo fica no `benchmark.py` |
| 5. Consistência | 100 reservas simultâneas no mesmo slot → 1 × 201 e 99 × 409, depois a convergência eventual |
| 6. Falhas | Derruba uma réplica ou o consumidor (`Runtime.halt`) e mostra failover, fila durável e DLQ |

As rajadas são disparadas pelo próprio gateway (`POST /gateway/demo/rajada`, com virtual threads), porque o navegador limita ~6 conexões simultâneas por origem. A queda é injetada por `POST /gateway/demo/derrubar/agendamento/{0|1}` e `POST /gateway/demo/derrubar/notificacao` (desligável com `app.demo.falhas-habilitadas=false`). Para religar um serviço derrubado:

```powershell
python .\scripts\religar.py                  # religa tudo o que estiver fora do ar
python .\scripts\religar.py agendamento-1    # ou só um serviço
# Docker: docker start monitoria-agendamento-1
```

---

## 8. Documentação Complementar da Equipe
- **Diário de Uso de IA & Guia de Código**: [`docs/DIARIO_IA.md`](docs/DIARIO_IA.md)
- **Roteiro da Apresentação (10 min) & FAQ**: [`docs/ROTEIRO_APRESENTACAO.md`](docs/ROTEIRO_APRESENTACAO.md)
- **Logs e Resultados Brutos**: [`docs/logs/teste_consistencia.log`](docs/logs/teste_consistencia.log), [`docs/logs/teste_tolerancia_falhas.log`](docs/logs/teste_tolerancia_falhas.log), [`docs/benchmark_results.json`](docs/benchmark_results.json)
