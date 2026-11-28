package br.com.cem.fccpd.monitoria.analytics.repository;

import br.com.cem.fccpd.monitoria.analytics.model.EstatisticaDisciplinaEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface EstatisticaDisciplinaRepository extends JpaRepository<EstatisticaDisciplinaEntity, String> {
    List<EstatisticaDisciplinaEntity> findAllByOrderByAgendamentosAtivosDesc();
}
