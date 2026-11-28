package br.com.cem.fccpd.monitoria.agendamento.repository;

import br.com.cem.fccpd.monitoria.agendamento.model.MonitorEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface MonitorRepository extends JpaRepository<MonitorEntity, Long> {
    List<MonitorEntity> findAllByOrderByIdAsc();
}
