package br.com.cem.fccpd.monitoria.notificacao.repository;

import br.com.cem.fccpd.monitoria.notificacao.model.EventoProcessadoEntity;
import br.com.cem.fccpd.monitoria.notificacao.model.EventoProcessadoId;
import org.springframework.data.jpa.repository.JpaRepository;

public interface EventoProcessadoRepository extends JpaRepository<EventoProcessadoEntity, EventoProcessadoId> {
}
