package br.com.cem.fccpd.monitoria.agendamento.controller;

import br.com.cem.fccpd.monitoria.agendamento.dto.RequestsDTO.AgendarRequest;
import br.com.cem.fccpd.monitoria.agendamento.model.AgendamentoEntity;
import br.com.cem.fccpd.monitoria.agendamento.repository.AgendamentoRepository;
import br.com.cem.fccpd.monitoria.agendamento.repository.OutboxEventoRepository;
import br.com.cem.fccpd.monitoria.agendamento.service.AgendamentoService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
public class AgendamentoController {

    private final AgendamentoService agendamentoService;
    private final AgendamentoRepository agendamentoRepository;
    private final OutboxEventoRepository outboxEventoRepository;

    public AgendamentoController(
            AgendamentoService agendamentoService,
            AgendamentoRepository agendamentoRepository,
            OutboxEventoRepository outboxEventoRepository) {
        this.agendamentoService = agendamentoService;
        this.agendamentoRepository = agendamentoRepository;
        this.outboxEventoRepository = outboxEventoRepository;
    }

    @PostMapping("/slots/{slotId}/agendar")
    public ResponseEntity<AgendamentoEntity> agendar(
            @PathVariable Long slotId,
            @RequestBody AgendarRequest request) {
        AgendamentoEntity agendamento = agendamentoService.agendar(slotId, request.alunoId());
        return ResponseEntity.status(HttpStatus.CREATED).body(agendamento);
    }

    @PostMapping("/agendamentos/{agendamentoId}/cancelar")
    public ResponseEntity<AgendamentoEntity> cancelar(@PathVariable Long agendamentoId) {
        return ResponseEntity.ok(agendamentoService.cancelar(agendamentoId));
    }

    @GetMapping("/agendamentos")
    public List<AgendamentoEntity> listar() {
        return agendamentoRepository.findAllByOrderByIdDesc();
    }

    @GetMapping("/agendamentos/outbox/pendentes")
    public Map<String, Long> contarOutboxPendentes() {
        return Map.of("pendentes", outboxEventoRepository.countByPublicadoFalse());
    }
}
