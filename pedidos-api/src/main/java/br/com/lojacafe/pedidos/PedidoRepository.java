package br.com.lojacafe.pedidos;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;

public interface PedidoRepository extends JpaRepository<Pedido, Long> {

    // Mais novo primeiro (o id desempata pedidos criados no mesmo instante).
    List<Pedido> findAllByOrderByCriadoEmDescIdDesc();
}
