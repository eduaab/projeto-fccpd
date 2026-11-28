package br.com.cem.fccpd.monitoria.agendamento.repository;

import br.com.cem.fccpd.monitoria.agendamento.model.AgendamentoEntity;
import br.com.cem.fccpd.monitoria.agendamento.model.StatusAgendamento;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;

public interface AgendamentoRepository extends JpaRepository<AgendamentoEntity, Long> {

    List<AgendamentoEntity> findAllByOrderByIdDesc();

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE AgendamentoEntity a
               SET a.status = :novoStatus,
                   a.dataHoraCancelamento = :agora
             WHERE a.id = :agendamentoId
               AND a.status = :statusAtual
            """)
    int cancelarSeAtivo(
            @Param("agendamentoId") Long agendamentoId,
            @Param("statusAtual") StatusAgendamento statusAtual,
            @Param("novoStatus") StatusAgendamento novoStatus,
            @Param("agora") Instant agora
    );
}
