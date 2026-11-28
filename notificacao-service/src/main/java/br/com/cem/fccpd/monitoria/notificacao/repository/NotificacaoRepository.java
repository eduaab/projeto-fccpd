package br.com.cem.fccpd.monitoria.notificacao.repository;

import br.com.cem.fccpd.monitoria.notificacao.model.NotificacaoEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface NotificacaoRepository extends JpaRepository<NotificacaoEntity, Long> {
    List<NotificacaoEntity> findTop100ByOrderByIdDesc();
}
