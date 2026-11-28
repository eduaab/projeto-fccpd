package br.com.cem.fccpd.monitoria.analytics.repository;

import br.com.cem.fccpd.monitoria.analytics.model.ExecucaoOtimizacaoEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface ExecucaoOtimizacaoRepository extends JpaRepository<ExecucaoOtimizacaoEntity, Long> {
    List<ExecucaoOtimizacaoEntity> findTop20ByOrderByIdDesc();
}
