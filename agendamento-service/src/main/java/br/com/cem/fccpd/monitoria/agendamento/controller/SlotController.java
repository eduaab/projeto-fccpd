package br.com.cem.fccpd.monitoria.agendamento.controller;

import br.com.cem.fccpd.monitoria.agendamento.dto.RequestsDTO.CriarSlotRequest;
import br.com.cem.fccpd.monitoria.agendamento.dto.RequestsDTO.CriarSlotsLoteRequest;
import br.com.cem.fccpd.monitoria.agendamento.exception.RecursoNaoEncontradoException;
import br.com.cem.fccpd.monitoria.agendamento.model.SlotEntity;
import br.com.cem.fccpd.monitoria.agendamento.model.StatusSlot;
import br.com.cem.fccpd.monitoria.agendamento.repository.MonitorRepository;
import br.com.cem.fccpd.monitoria.agendamento.repository.SlotRepository;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

@RestController
public class SlotController {

    private final SlotRepository slotRepository;
    private final MonitorRepository monitorRepository;

    public SlotController(SlotRepository slotRepository, MonitorRepository monitorRepository) {
        this.slotRepository = slotRepository;
        this.monitorRepository = monitorRepository;
    }

    @PostMapping("/monitores/{monitorId}/slots")
    public ResponseEntity<SlotEntity> cadastrar(
            @PathVariable Long monitorId,
            @RequestBody CriarSlotRequest request) {
        if (!monitorRepository.existsById(monitorId)) {
            throw new RecursoNaoEncontradoException("Monitor " + monitorId + " não encontrado.");
        }
        if (request.inicio() == null || request.fim() == null || !request.fim().isAfter(request.inicio())) {
            return ResponseEntity.badRequest().build();
        }
        SlotEntity salvo = slotRepository.save(new SlotEntity(monitorId, request.inicio(), request.fim()));
        return ResponseEntity.status(HttpStatus.CREATED).body(salvo);
    }

    @PostMapping("/monitores/{monitorId}/slots/lote")
    public ResponseEntity<List<SlotEntity>> cadastrarLote(
            @PathVariable Long monitorId,
            @RequestBody CriarSlotsLoteRequest request) {
        if (!monitorRepository.existsById(monitorId)) {
            throw new RecursoNaoEncontradoException("Monitor " + monitorId + " não encontrado.");
        }
        int quantidade = Math.min(Math.max(request.quantidade(), 1), 500);
        int duracao = request.duracaoMinutos() != null && request.duracaoMinutos() > 0
                ? request.duracaoMinutos() : 60;
        LocalDateTime base = request.inicioBase() != null
                ? request.inicioBase()
                : LocalDateTime.now().plusDays(1).withHour(8).withMinute(0).withSecond(0).withNano(0);

        List<SlotEntity> novos = new ArrayList<>(quantidade);
        for (int i = 0; i < quantidade; i++) {
            LocalDateTime inicio = base.plusMinutes((long) i * duracao);
            LocalDateTime fim = inicio.plusMinutes(duracao);
            novos.add(new SlotEntity(monitorId, inicio, fim));
        }
        return ResponseEntity.status(HttpStatus.CREATED).body(slotRepository.saveAll(novos));
    }

    @GetMapping("/monitores/{monitorId}/slots")
    public List<SlotEntity> listarDoMonitor(@PathVariable Long monitorId) {
        return slotRepository.findByMonitorIdOrderByInicioAsc(monitorId);
    }

    @GetMapping("/slots")
    public List<SlotEntity> listarTodos(@RequestParam(required = false) StatusSlot status) {
        if (status != null) {
            return slotRepository.findByStatusOrderByInicioAsc(status);
        }
        return slotRepository.findAllByOrderByIdAsc();
    }
}
