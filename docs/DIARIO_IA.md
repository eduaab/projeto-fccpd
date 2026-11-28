# Diário de Uso de IA — FCCPD Parte 2

Este documento registra como as ferramentas de Inteligência Artificial (Antigravity / Gemini e Claude) foram utilizadas no desenvolvimento da **Parte 2**, quais decisões arquiteturais foram debatidas e ajustadas, quais problemas reais apareceram na execução e onde está cada responsabilidade no código para que toda a equipe domine cada linha implementada.

---

## 1. Evolução da Parte 1 para a Parte 2 (O que pedimos e por quê)

- **Prompt inicial**: fornecemos o repositório da Parte 1 (`GMiranda21ML/projeto-fccpd`, sistema single-node de Agendamento de Monitorias com Spring Boot, `ConcurrentHashMap` e `ReentrantLock`) junto com os requisitos e a rubrica da Parte 2.
- **Decisões tomadas em conjunto com a IA**:
  1. **Stack**: mantivemos **Java 21 + Spring Boot 3.5.6** (em vez de migrar para Python/Node ou usar Spring Boot 4.1.1 que ainda introduzia mudanças de breaking APIs), aproveitando o conhecimento da equipe da Parte 1 e as bibliotecas já estáveis (`spring-boot-starter-data-jpa`, `spring-boot-starter-amqp`).
  2. **Granularidade de serviços**: em vez de pulverizar em micro-serviços artificiais (ex.: separar `Monitor` e `Slot` em bancos distintos), separamos apenas o que faz sentido arquiteturalmente: `api-gateway`, `agendamento-service` (2 réplicas no mesmo domínio ACID), `notificacao-service` (consumidor com retry/DLQ) e `analytics-service` (projeção eventual + motor paralelo CPU-bound).
  3. **Execução híbrida (Docker + Nativo)**: como o ambiente de desenvolvimento local não tinha Docker Desktop instalado, mas tinha OpenJDK 21, PostgreSQL 18 e Python 3.14, implementamos tanto o `docker-compose.yml` (com RabbitMQ 3.13 Management) quanto um broker AMQP 0-9-1 standalone (`local-amqp-broker` baseado em Apache Qpid Broker-J 9.2.1 com persistência Derby em disco) e uma instância isolada de PostgreSQL na porta `5433`.

---

## 2. Problemas Reais Encontrados, Diagnosticados e Resolvidos

Durante a implementação e os testes de carga reais, enfrentamos 5 problemas concretos que exigiram análise e correção de código (nenhum foi "varrido para debaixo do tapete"):

1. **`unknown protocol: classpath` no `local-amqp-broker` dentro de fat JAR Spring Boot**:
   - **Sintoma**: `SystemLauncher.startup(...)` falhava ao iniciar o Qpid empacotado pelo `spring-boot-maven-plugin`.
   - **Causa**: o `JarLauncher` do Spring Boot já registra um `URLStreamHandlerFactory` próprio antes do Qpid carregar, impedindo o Qpid de registrar o handler `classpath:system.properties`.
   - **Correção**: em `LocalAmqpBrokerMain.java`, copiamos `qpid-initial-config.json` e criamos `system.properties` no diretório de trabalho em disco, passando URLs `file:///` explícitas.
2. **`No compatible authentication mechanism found` entre `amqp-client` e Qpid**:
   - **Sintoma**: `agendamento-1` não autenticava em `127.0.0.1:5672` porque o servidor oferecia apenas `[CRAM-MD5 SCRAM-SHA-1 SCRAM-SHA-256]`.
   - **Causa**: por segurança padrão, o Qpid desabilita o mecanismo SASL `PLAIN` em portas sem TLS.
   - **Correção**: adicionamos `"secureOnlyMechanisms": []` no `authenticationproviders` do arquivo `qpid-initial-config.json`.
3. **Compatibilidade AMQP 0-9-1 entre RabbitMQ e Qpid**:
   - **Decisão**: `publisher-confirm-type=correlated` e `basic.nack` são extensões do RabbitMQ não suportadas pelo Qpid Broker-J em AMQP 0-9-1 padrão.
   - **Correção**: usamos `channelTransacted=true` (`tx.select/tx.commit`) no perfil padrão/local, `publisher-confirm-type=correlated` no perfil `docker`, `channel.basicAck` / `channel.basicReject` nos consumidores e roteamento explícito para `monitoria.dlx` após 3 retries.
4. **Tempestade de canais AMQP no `OutboxRelayService` sob carga de 100 threads (`channelMax limit is reached`)**:
   - **Sintoma**: no primeiro benchmark com 100 threads simultâneas, o `@Async` do `OutboxRelayService` (rodando sobre Virtual Threads) disparou centenas de tarefas concorrentes, saturando os canais AMQP do broker e segurando conexões Hikari até causar `Read timed out`.
   - **Correção**: substituímos `@Async` por um worker único coalescido (`Executors.newSingleThreadExecutor` + `AtomicBoolean relayAgendado` + `ReentrantLock` + `TransactionTemplate`), drenando o outbox em lotes de 50 com `FOR UPDATE SKIP LOCKED`, além de aumentar o pool Hikari para `30`.
5. **Falsos positivos de `DOWN` no `api-gateway` sob carga intensa**:
   - **Sintoma**: o healthcheck periódico consultava `/actuator/health` (que sonda banco e AMQP) com timeout curto de `800 ms`, derrubando réplicas saudáveis durante picos de 100 threads. Além disso, o `HttpClient` tentava upgrade HTTP/2 (`h2c`).
   - **Correção**: fixamos `HttpClient.Version.HTTP_1_1` no `GatewayProxyController` e `UpstreamHealthRegistry`, trocamos o probe periódico para `/actuator/health/liveness` com tolerância de 2 falhas consecutivas (mantendo failover imediato em falha real de requisição).
6. **Limitação do navegador para rajadas concorrentes e injeção real de queda na demo ao vivo**:
   - **Sintoma**: navegadores limitam conexões HTTP/1.1 simultâneas por origem (~6 conexões), o que enfraquecia a disputa de 100 reservas simultâneas pelo painel web. Além disso, derrubar processos via `taskkill` no terminal durante a apresentação atrapalhava o fluxo visual.
   - **Correção**: adicionamos `DemoController` (`/gateway/demo/rajada`) usando Virtual Threads + `CountDownLatch` + `Semaphore` para disparar rajadas realmente simultâneas dentro do próprio gateway; adicionamos `FalhaSimuladaController` (`/admin/derrubar` e `/notificacoes/admin/derrubar`) usando `Runtime.halt(137)` (protegido por `app.demo.falhas-habilitadas`) + o script `scripts/religar.py` para religar serviços no modo nativo Windows; evoluímos o `index.html` para um roteiro guiado de 8 etapas (0 a 7) cobrindo cada item da rubrica, além do painel técnico completo; e corrigimos o `.gitignore` com `!docs/logs/*.log` (para versionar os logs de evidência) e `derby.log` (para ignorar log temporário do Derby).

---

## 3. Mapa de Código para Estudo da Equipe (Entendendo Cada Arquivo)

- **Mensageria compartilhada (`common-events`)**:
  - `AmqpConstants.java`: nomes de exchanges, filas duráveis, routing keys e DLQ.
  - `AgendamentoEvento.java` e `DeadLetterEvento.java`: contratos JSON imutáveis (`record`).
- **Gateway (`api-gateway`)**:
  - `UpstreamHealthRegistry.java`: lista de réplicas, ponteiro atômico Round-Robin e sonda periódica `/actuator/health/liveness`.
  - `GatewayProxyController.java`: encaminha HTTP por prefixo, aplica failover/retry automático nas réplicas de agendamento e injeta `X-Gateway-Upstream`, `X-Gateway-Attempts` e `X-Gateway-Failover`.
  - `DemoController.java`: endpoint `/gateway/demo/rajada` (rajadas simultâneas com Virtual Threads) e `/gateway/demo/derrubar/*` para a demonstração ao vivo.
  - `static/index.html`: painel interativo com **Roteiro da demonstração** (Etapas 0 a 7 alinhadas à rubrica) e **Painel técnico** ao vivo.
- **Núcleo transacional (`agendamento-service`)**:
  - `SlotRepository.java`: `atualizarStatusSeAtual` faz o `UPDATE` atômico condicional no PostgreSQL que impede *double booking*.
  - `AgendamentoService.java`: coordena `agendar` e `cancelar` na mesma transação ACID do `OutboxEventoEntity` e dispara o relay após o commit (`TransactionSynchronization.afterCommit`).
  - `OutboxRelayService.java`: drena `outbox_eventos` com `FOR UPDATE SKIP LOCKED` sem duplicação entre `agendamento-1` e `agendamento-2`.
- **Notificações (`notificacao-service`)**:
  - `NotificacaoConsumer.java`: consumo com `AcknowledgeMode.MANUAL`, verificação em `eventos_processados`, loop de retry (`200ms`, `500ms`, `1000ms`), publicação na DLQ em caso de exaustão e `basicAck` somente após commit.
  - `NotificacaoController.java`: consulta histórico, DLQ, alterna simulação de falha e executa `/dlq/reprocessar`.
- **Analytics e Paralelismo (`analytics-service`)**:
  - `AnalyticsConsumer.java`: mantém `estatisticas_disciplina` de forma eventualmente consistente e idempotente.
  - `OtimizacaoGradeEngine.java`: algoritmo paralelo (`ExecutorService` fixo, chunks independentes sem lock, SHA-256 por worker thread) + redução serial canônica e validação de igualdade de checksums.

---

## 4. Prompts Relevantes e Decisões (Sugestões Aceitas e Rejeitadas)

Na reta final usamos o **Claude** como revisor independente: ele recebeu a rubrica e o enunciado, leu o código e avaliou item por item; depois pedimos melhorias no painel. O **Antigravity** revisou as mudanças feitas pelo Claude. Abaixo, os prompts principais e o que fizemos com cada sugestão.

### 4.1 Revisão contra a rubrica (Claude)
**Prompt:** *"faça a correção do projeto de acordo com o que foi pedido, veja se atende tudo"* (com a rubrica e o enunciado da Entrega 2 anexados).

| Sugestão | Decisão | Justificativa |
| :--- | :--- | :--- |
| O repositório só tinha o "Initial commit": todo o código estava fora do Git | **Aceita** | Sem isso o link entregue estaria vazio. Fizemos commits separados por serviço. |
| O `.gitignore` ignorava `*.log`, o que deixava de fora `docs/logs/`, citado no README como evidência | **Aceita** | Liberamos `!docs/logs/*.log` e passamos a ignorar o `derby.log` da raiz. |
| O `DIARIO_IA.md` não tinha prompts nem sugestões aceitas e rejeitadas | **Aceita** | Origem desta seção. |
| O texto dizia "saturação em 6 threads", mas 16 threads teve o maior speedup | **Aceita** | Reescrevemos a interpretação: de 6 a 16 threads a variação fica dentro do desvio padrão. |
| O Docker Compose nunca foi executado, mas aparecia como "Opção A" | **Aceita** | O modo nativo virou a opção principal, com pré-requisitos; o Docker ficou como alternativa marcada como não validada. |
| O gateway repete POST na outra réplica também em timeout e HTTP 5xx, não só em falha de conexão; se a resposta se perder, o aluno pode receber 409 de uma reserva que deu certo | **Rejeitada nesta entrega** | Mudar a lógica de failover às vésperas da apresentação traria risco ao cenário de queda, que é o principal da demonstração. O caso não causa *double booking* (o banco impede), só uma resposta enganosa ao cliente. Fica registrado como limitação conhecida. |
| No modo nativo (`channelTransacted`), o commit AMQP acontece depois do commit no PostgreSQL; se o broker cair exatamente entre os dois, o evento fica marcado como publicado sem ter sido entregue | **Rejeitada nesta entrega** | A janela é de milissegundos e só existe no broker local; no perfil Docker (RabbitMQ) usamos *publisher confirms*, que não têm esse problema. A correção exigiria reestruturar o relay. Fica como limitação conhecida. |
| No analytics, `basicReject(requeue=true)` reentrega sem fim uma mensagem que sempre falha | **Rejeitada nesta entrega** | O consumidor de analytics é idempotente e não tem cenário de falha simulada; a DLQ foi priorizada no consumidor de notificações, que é o que tem falhas externas. |

**Prompt:** *"é obrigatório funcionar em Docker?"* → O enunciado aceita "docker compose up **ou um script**". Mantivemos o `start-local.ps1` como forma oficial de execução.

### 4.2 Painel de demonstração (Claude)
**Prompts:** *"melhore o front também"* e, depois, *"melhore ainda mais o front, pra deixar ainda mais fácil de demonstrar pro professor tudo, mas tem que estar bem bonito e funcional"*.

| Sugestão | Decisão | Justificativa |
| :--- | :--- | :--- |
| Trocar o painel de JSON cru por topologia ao vivo, indicadores, gráficos e registro de eventos | **Aceita** | Facilita mostrar o estado do sistema durante a apresentação. |
| Roteiro guiado com uma etapa por requisito (0 a 7), cada uma com botão, evidência e veredito | **Aceita** | Cada item da rubrica passa a ter uma demonstração reproduzível em um clique. |
| Disparar as rajadas pelo próprio gateway (`/gateway/demo/rajada`, virtual threads + `CountDownLatch`) | **Aceita** | O navegador limita ~6 conexões simultâneas por origem; sem isso, a "corrida de 100" não seria realmente concorrente. |
| Endpoint que derruba o processo com `Runtime.halt(137)` (`FalhaSimuladaController`) | **Aceita, com proteção** | Simula um `kill -9` sem sair do navegador. Fica atrás da flag `app.demo.falhas-habilitadas` para poder ser desligado. |
| Script `scripts/religar.py` para subir de volta o serviço derrubado | **Aceita** | Reaproveita os comandos do `pids.json` e acrescenta ao mesmo log, sem perder evidência. |

Validação: o gateway foi compilado e testado contra réplicas simuladas (corrida de 100 → 1×201 e 99×409; com uma réplica derrubada, 30/30 reservas com 201), e todas as etapas do painel foram clicadas contra um simulador antes de rodar no sistema real.

### 4.3 Revisão das mudanças do painel (Antigravity)
| Sugestão | Decisão | Justificativa |
| :--- | :--- | :--- |
| A etapa 6B usava sempre os mesmos `alunoId` e acusava duplicata falsa ao ser repetida | **Aceita** | Agora cada execução gera um `alunoBase` próprio. |
| Depois da etapa 4 (~900 eventos), o backlog podia contaminar a contagem da 6B; esperar o outbox drenar antes de medir | **Aceita parcialmente** | O Claude apontou que outbox vazio não garante fila drenada (o backlog fica no broker). O que resolveu foi validar a entrega pelos alunos daquela rodada, e não pelo total de notificações. |
| Reduzir o padrão do benchmark ao vivo para 50 requisições × 2 repetições | **Aceita** | A demonstração fica mais rápida; o benchmark completo (100 × 3) continua no `scripts/benchmark.py`. |
| Abrir os arquivos de log do `religar.py` com `with open(...)` | **Aceita** | Evita handles abertos no processo pai; o filho já herdou os descritores. |
| Atualizar `DIARIO_IA.md` e `ROTEIRO_APRESENTACAO.md` com as novidades do painel | **Aceita** | Mantém a documentação fiel ao código final. |

### 4.4 Como validamos o que a IA produziu
- Todo código gerado passou por compilação (`mvnw package`) e pelos scripts `test_e2e.py`, `test_consistencia.py` e `test_tolerancia_falhas.py` antes de entrar no repositório.
- Os números do README vêm de execuções reais (`docs/benchmark_results.json`, `docs/logs/`), não de estimativas da IA.
- Sugestões que mexiam no caminho crítico perto da entrega foram avaliadas pelo risco e, quando rejeitadas, ficaram registradas como limitação conhecida (seção 4.1).

