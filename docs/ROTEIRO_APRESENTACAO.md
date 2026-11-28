# Roteiro de Apresentação (10 Minutos) — FCCPD Parte 2

## Divisão Sugerida do Tempo (para toda a equipe participar)

1. **0:00 – 1:30 | Contexto e Arquitetura Distribuída (Integrante 1)**
   - Lembrar a Parte 1 (single-node com `ConcurrentHashMap` + `ReentrantLock`) e explicar o salto para a Parte 2.
   - Mostrar o diagrama do `README.md` e justificar cada serviço separado: `api-gateway` (`:8080`), 2 réplicas `agendamento-service` (`:8081` e `:8082`), PostgreSQL, Broker AMQP (`:5672`), `notificacao-service` (`:8083`) e `analytics-service` (`:8084`).

2. **1:30 – 3:30 | Comunicação Assíncrona e Consistência (Integrante 2)**
   - Explicar o **modelo híbrido**: Consistência Forte no `agendamento-service` (`UPDATE ... WHERE status = 'DISPONIVEL'` + índice único parcial `uq_agendamento_slot_ativo`) vs Consistência Eventual em `notificacao-service` e `analytics-service`.
   - Explicar **Transactional Outbox** (`FOR UPDATE SKIP LOCKED`), filas duráveis, `MessageDeliveryMode.PERSISTENT`, `AcknowledgeMode.MANUAL`, idempotência em `eventos_processados` e `DLQ`.
   - **Demo ao vivo (1)**: usar a **Etapa 2** (rastreamento do evento + consumidor lento + retry) e a **Etapa 5** do painel (`http://127.0.0.1:8080`) — que dispara 100 requisições simultâneas pelo `/gateway/demo/rajada` resultando em `1× 201 Created` e `99× 409 Conflict` divididas entre `agendamento-1` e `agendamento-2` — ou rodar `python .\scripts\test_consistencia.py`.

3. **3:30 – 6:30 | Tolerância a Falhas ao Vivo (Integrante 3)**
   - **Demo ao vivo (2)**: na **Etapa 6** do painel (`http://127.0.0.1:8080`), mostrar a topologia ao vivo com tudo `UP` e executar os 3 cenários clicando nos botões:
     1. Derrubar `agendamento-1` (`Runtime.halt(137)`) → failover automático do Gateway para `agendamento-2` (`30/30` reservas `201`) → religar com `python .\scripts\religar.py agendamento-1` e mostrar recuperação automática.
     2. Derrubar `notificacao-service` → 10 reservas seguem retornando `201` → mensagens aguardam na fila durável → religar com `python .\scripts\religar.py notificacao-service` e mostrar drenagem `10/10` sem duplicatas.
     3. Falha `PERMANENTE` → 3 retries com backoff (`200/500/1000ms`) → DLQ → reprocessamento entregando o evento.
   - *(Opcional como backup/auditoria)*: mostrar `docs/logs/teste_tolerancia_falhas.log` gerado por `python .\scripts\test_tolerancia_falhas.py`.

4. **6:30 – 9:00 | Paralelismo com Ganho e Avaliação de Desempenho (Integrante 4)**
   - Explicar `OtimizacaoGradeEngine.java`: 8.000 alunos × 400 slots × 800 iterações SHA-256 sem locks na Fase 1 e redução serial de checksum na Fase 2.
   - Mostrar os 2 gráficos em `docs/charts/` e as tabelas do `README.md`:
     - Paralelismo: `894,72 ms` (1 thread) → `207,64 ms` (6 threads, **4,31×** speedup) e saturação acima dos 6 núcleos físicos (SMT + Lei de Amdahl).
     - Carga HTTP: explicar por que `102,41 req/s` no Gateway + 2 réplicas revela o gargalo real de escrita ACID no PostgreSQL único e o salto extra de proxy.
   - **Demo ao vivo (3)**: executar a **Etapa 3** (gráfico de speedup ao vivo de 1 a 12 threads com checksum idêntico) e a **Etapa 4** (benchmark de carga HTTP ao vivo no painel).

5. **9:00 – 10:00 | Encerramento e Perguntas**
   - Resumir aprendizados e abrir para perguntas da banca.

---

## Perguntas Prováveis do Professor (FAQ Rápido)

- **P1: "Por que vocês tiraram o `ReentrantLock` da Parte 1?"**
  - *Resposta*: `ReentrantLock` só sincroniza threads dentro da mesma JVM. Com duas réplicas (`agendamento-1` e `agendamento-2`), duas requisições no mesmo slot poderiam passar simultaneamente pelos locks locais de processos diferentes. Movemos a exclusão mútua para o PostgreSQL via `UPDATE` atômico condicional + índice único parcial `uq_agendamento_slot_ativo`.

- **P2: "Se o `agendamento-service` cair exatamente entre salvar o agendamento no banco e publicar no RabbitMQ?"**
  - *Resposta*: Não perde o evento porque usamos **Transactional Outbox**. O registro em `outbox_eventos` é inserido na **mesma transação ACID** do agendamento. Quando a réplica volta (ou a outra réplica executa o `OutboxRelayService`), `FOR UPDATE SKIP LOCKED` pega o evento pendente e publica no broker.

- **P3: "E se o consumidor receber a mesma mensagem duas vezes (ex.: caiu logo antes de enviar o ACK)?"**
  - *Resposta*: Temos garantia de idempotência na tabela `eventos_processados` com chave primária `(event_id, consumidor)`. Antes de gravar a notificação ou incrementar a estatística, o consumidor verifica/insere nessa chave na mesma transação; duplicatas são ignoradas e recebem `basicAck` normalmente.

- **P4: "Por que o speedup do paralelismo parou perto de 4,3×–4,6× se o processador aparece com 12 threads no Windows?"**
  - *Resposta*: O Ryzen 5 2600 tem **6 núcleos físicos** e 12 threads lógicas (SMT). Tarefas pesadas de ALU/SHA-256 saturam as unidades de execução físicas a partir de 6 threads; além disso há a fração serial da Lei de Amdahl (preparação do array + redução global do checksum) e compartilhamento da CPU com os outros processos do sistema.

- **P5: "Por que 2 réplicas atrás do Gateway não dobraram o throughput HTTP no benchmark?"**
  - *Resposta*: Porque cada requisição ganha um salto HTTP extra pelo `api-gateway`, e ambas as réplicas ainda compartilham o mesmo gargalo de escrita ACID (disco/WAL) no nó único de PostgreSQL. O ganho imediato das 2 réplicas aqui é **alta disponibilidade e failover sem erro**, provado no Cenário 1 de tolerância a falhas.
