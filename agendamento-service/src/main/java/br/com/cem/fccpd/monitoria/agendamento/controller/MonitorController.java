package br.com.cem.fccpd.monitoria.agendamento.controller;

import br.com.cem.fccpd.monitoria.agendamento.dto.RequestsDTO.CriarMonitorRequest;
import br.com.cem.fccpd.monitoria.agendamento.model.MonitorEntity;
import br.com.cem.fccpd.monitoria.agendamento.repository.MonitorRepository;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/monitores")
public class MonitorController {

    private final MonitorRepository monitorRepository;

    public MonitorController(MonitorRepository monitorRepository) {
        this.monitorRepository = monitorRepository;
    }

    @PostMapping
    public ResponseEntity<MonitorEntity> cadastrar(@RequestBody CriarMonitorRequest request) {
        if (request.nome() == null || request.nome().isBlank()
                || request.disciplina() == null || request.disciplina().isBlank()) {
            return ResponseEntity.badRequest().build();
        }
        MonitorEntity salvo = monitorRepository.save(
                new MonitorEntity(request.nome().trim(), request.disciplina().trim(), request.avaliacaoMedia()));
        return ResponseEntity.status(HttpStatus.CREATED).body(salvo);
    }

    @GetMapping
    public List<MonitorEntity> listar() {
        return monitorRepository.findAllByOrderByIdAsc();
    }
}
