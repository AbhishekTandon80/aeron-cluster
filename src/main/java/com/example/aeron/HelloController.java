package com.example.aeron;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;

@RestController
public class HelloController {

    private BasicAuctionClusterClient client = null; // BasicAuctionClusterClient.initialize(); // BasicAuctionClusterClient.initialize();

    public HelloController() throws InterruptedException {
        System.out.println("Initializing BasicAuctionClusterClient...");
    }



    @Operation(summary = "Say hello", description = "Returns a simple greeting message")
    @ApiResponse(responseCode = "200", description = "Greeting message returned successfully")
    @GetMapping("/hello")
    public String hello() {
        return "Hello, World!";
    }

    @Operation(summary = "Send request", description = "Sends a request with a number and returns a response")
    @ApiResponse(responseCode = "200", description = "Request processed successfully")
    @GetMapping("/sendRequest")
    public String sendRequest(@RequestParam int num) throws InterruptedException {
        System.out.println("Received request with num: " + num);
        try {
            return client.bidInAuction2(num);
        } catch (RuntimeException ex) {
            ex.printStackTrace();
        }
        return "test"; //client.bidInAuction2(num);
    }


    @Operation(summary = "Send request", description = "Sends a request with a number and returns a response")
    @ApiResponse(responseCode = "200", description = "Request processed successfully")
    @GetMapping("/sendRequest2")
    public String sendRequestWithMessage(@RequestParam int num, @RequestBody String body) throws InterruptedException {
        System.out.println("Received request with num: " + num + " and body: " + body);
        try {
            return client.bidInAuction2(num);
        } catch (RuntimeException ex) {
            ex.printStackTrace();
        }
        return "test"; //client.bidInAuction2(num);
    }

}
