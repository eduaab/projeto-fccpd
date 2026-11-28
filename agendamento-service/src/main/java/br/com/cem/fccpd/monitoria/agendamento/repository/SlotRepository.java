package br.com.cem.fccpd.monitoria.agendamento.repository;

import br.com.cem.fccpd.monitoria.agendamento.model.SlotEntity;
import br.com.cem.fccpd.monitoria.agendamento.model.StatusSlot;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface SlotRepository extends JpaRepository<SlotEntity, Long> {

    List<SlotEntity> findByMonitorIdOrderByInicioAsc(Long monitorId);

    List<SlotEntity> findByStatusOrderByInicioAsc(StatusSlot status);

    List<SlotEntity> findAllByOrderByIdAsc();

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE SlotEntity s
               SET s.status = :novoStatus,
                   s.version = s.version + 1
             WHERE s.id = :slotId
               AND s.status = :statusAtual
            """)
    int atualizarStatusSeAtual(
            @Param("slotId") Long slotId,
            @Param("statusAtual") StatusSlot statusAtual,
            @Param("novoStatus") StatusSlot novoStatus
    );
}
