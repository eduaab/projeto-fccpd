package br.com.cem.fccpd.monitoria.analytics.repository;

import br.com.cem.fccpd.monitoria.analytics.model.EventoProcessadoEntity;
import br.com.cem.fccpd.monitoria.analytics.model.EventoProcessadoId;
import org.springframework.data.jpa.repository.JpaRepository;

public interface EventoProcessadoRepository extends JpaRepository<EventoProcessadoEntity, EventoProcessadoId> {
}
