package br.com.cem.fccpd.monitoria.notificacao.repository;

import br.com.cem.fccpd.monitoria.notificacao.model.NotificacaoDlqEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface NotificacaoDlqRepository extends JpaRepository<NotificacaoDlqEntity, Long> {
    List<NotificacaoDlqEntity> findAllByOrderByIdDesc();

    List<NotificacaoDlqEntity> findByReprocessadoFalseOrderByIdAsc();
}
