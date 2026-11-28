package br.com.cem.fccpd.monitoria.agendamento.repository;

import br.com.cem.fccpd.monitoria.agendamento.model.OutboxEventoEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.util.List;

public interface OutboxEventoRepository extends JpaRepository<OutboxEventoEntity, Long> {

    @Query(value = """
            SELECT *
              FROM outbox_eventos
             WHERE publicado = FALSE
             ORDER BY id ASC
             LIMIT 50
             FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEventoEntity> buscarPendentesComSkipLocked();

    long countByPublicadoFalse();
}
