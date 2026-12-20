package com.example.Reactive_programming.demo.service;

import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;

import java.util.ArrayList;
import java.util.List;

@Service
public class FluxLearnService {

    public Flux<String> getFlux() {
        return Flux.just("Rahman", "Tannu", "Gabbar", "Rocky");
    }

    // Flux from Iterable
    List<String> items = List.of("Apple", "Banana", "Onion", "Tomato");
    public Flux<String> getFluxItems (){
        return Flux.fromIterable(items);
    }

    // map operator
    public Flux<String> mapFluxOperator_example(){
        Flux<String> map = getFlux().map(String::toUpperCase);
        return map;
    }
}
