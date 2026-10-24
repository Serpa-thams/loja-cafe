package br.com.lojacafe.pedidos;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;

public interface OutboxRepository extends JpaRepository<Outbox, Long> {

    // Pendentes, na ordem em que foram gravados.
    List<Outbox> findByPublicadoEmIsNullOrderByIdAsc();
}
