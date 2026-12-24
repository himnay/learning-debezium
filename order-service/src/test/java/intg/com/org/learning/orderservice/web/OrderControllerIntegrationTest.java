package com.org.learning.orderservice.web;

import com.org.learning.orderservice.repository.OrderRepository;
import com.org.learning.orderservice.web.dto.OrderRequest;
import com.org.learning.orderservice.web.dto.OrderResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.ObjectMapper;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@Testcontainers
@AutoConfigureMockMvc
@ActiveProfiles("local")
class OrderControllerIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18-alpine");

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUp() {
        orderRepository.deleteAll();
    }

    @Test
    void orderLifecycle_createUpdateDelete() throws Exception {
        // create
        var request = new OrderRequest("customer-1", "laptop", 2, new BigDecimal("1299.99"));
        var body = mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("NEW"))
                .andReturn().getResponse().getContentAsString();
        var created = objectMapper.readValue(body, OrderResponse.class);

        // read: the same order, down to the last digit of its timestamps
        var stored = mockMvc.perform(get("/api/v1/orders/{id}", created.id()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(objectMapper.readValue(stored, OrderResponse.class)).isEqualTo(created);

        // update status
        mockMvc.perform(patch("/api/v1/orders/{id}/status", created.id())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"status\":\"CONFIRMED\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CONFIRMED"));

        // delete
        mockMvc.perform(delete("/api/v1/orders/{id}", created.id()))
                .andExpect(status().isNoContent());

        assertThat(orderRepository.count()).isZero();
    }

    /** Without it, "before" is empty in the update events, and nothing else would fail. */
    @Test
    void flywayMigration_setsReplicaIdentityFull() {
        var replicaIdentity = jdbcTemplate.queryForObject(
                "SELECT relreplident FROM pg_class WHERE oid = 'orders'::regclass", String.class);

        assertThat(replicaIdentity).isEqualTo("f");
    }
}
