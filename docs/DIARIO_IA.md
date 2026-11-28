# Diário de Uso de IA — FCCPD Parte 2

Este documento registra como a Inteligência Artificial (Antigravity / Gemini) foi utilizada no desenvolvimento da **Parte 2**, quais decisões arquiteturais foram debatidas e ajustadas, quais problemas reais apareceram na execução e onde está cada responsabilidade no código para que toda a equipe domine cada linha implementada.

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
