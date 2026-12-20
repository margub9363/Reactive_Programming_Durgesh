package com.example.Reactive_programming.demo;

import com.example.Reactive_programming.demo.service.FluxLearnService;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.sql.SQLOutput;
import java.util.function.Consumer;

@SpringBootTest
class DemoApplicationTests {

	@Test
	void contextLoads() {
	}

	@Test
	public void testing_mono_wth_subscriber() {
		System.out.println("test started");

		Mono<String> monoPublisher = Mono.just("Testing");
		monoPublisher.subscribe(new Subscriber<String>() {
			@Override
			public void onSubscribe(Subscription subscription) {
				System.out.println("onSubscribe -> Subscription Successful");
				subscription.request(1);
//				subscription.request(1);
			}

			@Override
			public void onNext(String s) {
				System.out.println("onNext -> Give me the next item");
			}

			@Override
			public void onError(Throwable throwable) {
				System.out.println("onError -> Got Some error");
			}

			@Override
			public void onComplete() {
				System.out.println("onComplete -> subscription got completed");
			}
		});
	}

	@Test
	public void testing_mono_wth_consumer() {
		System.out.println("test started");

		Mono<String> monoPublisher = Mono.just("Testing");
		monoPublisher.subscribe(new Consumer<String>() {
			@Override
			public void accept(String s) {
				System.out.println("accept method called");
				System.out.println(s);
			}
		});
	}

	@Test
	public void testing_flux_usingLambda() {
		System.out.println("test started for mono lambda");

		Mono<String> monoPublisher = Mono.just("Testing");
		monoPublisher.subscribe(System.out::println);
	}


	@Autowired
	private FluxLearnService fluxLearnService;


	@Test
	void simpleFluxTest() {
		this.fluxLearnService.getFlux().subscribe(data -> {
			System.out.println(data);
			System.out.println("Done with Simple Flux Test");
		});
	}

	//	Testing Flux from Iterable
	@Test
	void testing_getFluxItems(){
		this.fluxLearnService.getFluxItems().subscribe(System.out::println);
	}

	@Test
	void testing_mapFluxOperator_example() {
		this.fluxLearnService.mapFluxOperator_example().log().subscribe(System.out::println);
	}

	//	testing with StepVerifier
	@Test
	void testing_mapFluxOperator_example_with_step_verifier() {
		Flux<String> flux = fluxLearnService.getFlux();
		StepVerifier.create(flux).expectNextCount(4).expectComplete().verify();
	}

	// this will fail
	@Test
	void testing_mapFluxOperator_example_with_step_verifier_() {
		Flux<String> flux = fluxLearnService.getFlux();
		StepVerifier
				.create(flux)
				.expectNextCount(4)
				.expectNext("Tannu")
				.expectComplete()
				.verify();

	}

	// this will fail
	@Test
	void testing_mapFluxOperator_example_with_step_verifier_2_fix_() {
		Flux<String> flux = fluxLearnService.getFlux();
		StepVerifier
				.create(flux)
				.expectNext("Rahman")
				.expectNext("Tannu")
				.expectNext("Gabbar")
				.expectNext("Rocky")
				.verifyComplete();

	}

	// this will fail
	@Test
	void testing_mapFluxOperator_example_with_step_verifier_2_fix() {
		Flux<String> flux = fluxLearnService.getFlux();
		StepVerifier
				.create(flux)
				.expectNextCount(2)
				.expectNext("Gabbar","Rocky")
				.verifyComplete();

	}

}
