package com.example.Reactive_programming.demo;

import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import org.springframework.boot.test.context.SpringBootTest;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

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




}
