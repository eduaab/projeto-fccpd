-- Schema oficial do Sistema Distribuído de Agendamento de Monitorias (FCCPD Parte 2)
-- Executado na inicialização do PostgreSQL antes de subir os serviços (ddl-auto=validate).

CREATE TABLE IF NOT EXISTS monitores (
    id BIGSERIAL PRIMARY KEY,
    nome VARCHAR(120) NOT NULL,
    disciplina VARCHAR(120) NOT NULL,
    avaliacao_media DOUBLE PRECISION NOT NULL DEFAULT 4.8,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS slots (
    id BIGSERIAL PRIMARY KEY,
    monitor_id BIGINT NOT NULL REFERENCES monitores(id) ON DELETE CASCADE,
    inicio TIMESTAMP NOT NULL,
    fim TIMESTAMP NOT NULL,
    status VARCHAR(30) NOT NULL DEFAULT 'DISPONIVEL',
    version BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT chk_slots_status CHECK (status IN ('DISPONIVEL', 'RESERVADO')),
    CONSTRAINT chk_slots_intervalo CHECK (fim > inicio)
);

CREATE INDEX IF NOT EXISTS idx_slots_monitor_status ON slots (monitor_id, status);

CREATE TABLE IF NOT EXISTS agendamentos (
    id BIGSERIAL PRIMARY KEY,
    slot_id BIGINT NOT NULL REFERENCES slots(id) ON DELETE CASCADE,
    aluno_id BIGINT NOT NULL,
    status VARCHAR(30) NOT NULL DEFAULT 'CONFIRMADO',
    data_hora_criacao TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    data_hora_cancelamento TIMESTAMPTZ NULL,
    instancia_processadora VARCHAR(80) NOT NULL,
    CONSTRAINT chk_agendamentos_status CHECK (status IN ('CONFIRMADO', 'CANCELADO'))
);

-- Garantia estrutural no banco contra double booking mesmo sob concorrência extrema distribuída:
-- apenas UM agendamento CONFIRMADO pode existir por slot_id.
CREATE UNIQUE INDEX IF NOT EXISTS uq_agendamento_slot_ativo
    ON agendamentos (slot_id)
    WHERE status = 'CONFIRMADO';

CREATE INDEX IF NOT EXISTS idx_agendamentos_aluno ON agendamentos (aluno_id);

CREATE TABLE IF NOT EXISTS outbox_eventos (
    id BIGSERIAL PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL UNIQUE,
    routing_key VARCHAR(120) NOT NULL,
    payload_json TEXT NOT NULL,
    publicado BOOLEAN NOT NULL DEFAULT FALSE,
    tentativas INTEGER NOT NULL DEFAULT 0,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    publicado_em TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_pendentes
    ON outbox_eventos (publicado, id)
    WHERE publicado = FALSE;

CREATE TABLE IF NOT EXISTS eventos_processados (
    event_id VARCHAR(64) NOT NULL,
    consumidor VARCHAR(80) NOT NULL,
    processado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_id, consumidor)
);

CREATE TABLE IF NOT EXISTS notificacoes (
    id BIGSERIAL PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL UNIQUE,
    agendamento_id BIGINT NOT NULL,
    aluno_id BIGINT NOT NULL,
    disciplina VARCHAR(120) NOT NULL,
    tipo VARCHAR(60) NOT NULL,
    mensagem TEXT NOT NULL,
    status VARCHAR(30) NOT NULL,
    tentativas INTEGER NOT NULL DEFAULT 1,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_notificacoes_aluno ON notificacoes (aluno_id);

CREATE TABLE IF NOT EXISTS notificacoes_dlq (
    id BIGSERIAL PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL,
    motivo_erro TEXT NOT NULL,
    tentativas INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    reprocessado BOOLEAN NOT NULL DEFAULT FALSE,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS estatisticas_disciplina (
    disciplina VARCHAR(120) PRIMARY KEY,
    total_confirmados BIGINT NOT NULL DEFAULT 0,
    total_cancelados BIGINT NOT NULL DEFAULT 0,
    agendamentos_ativos BIGINT NOT NULL DEFAULT 0,
    ultimo_evento_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS analytics_execucoes_otimizacao (
    id BIGSERIAL PRIMARY KEY,
    modo VARCHAR(20) NOT NULL,
    threads INTEGER NOT NULL,
    total_alunos INTEGER NOT NULL,
    total_slots INTEGER NOT NULL,
    iteracoes_hash INTEGER NOT NULL,
    tempo_ms DOUBLE PRECISION NOT NULL,
    tempo_fase_paralela_ms DOUBLE PRECISION NOT NULL,
    tempo_fase_serial_ms DOUBLE PRECISION NOT NULL,
    throughput_alunos_seg DOUBLE PRECISION NOT NULL,
    score_medio DOUBLE PRECISION NOT NULL,
    checksum_global VARCHAR(128) NOT NULL,
    executado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
