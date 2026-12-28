package com.hmdp.controller;

import com.hmdp.dto.UserDTO;
import com.hmdp.service.ConsultantService;
import com.hmdp.utils.UserHolder;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/chat")
public class ChatController {

    private final ConsultantService consultantService;

    public ChatController(ConsultantService consultantService) {
        this.consultantService = consultantService;
    }

    @GetMapping(produces = "text/plain;charset=utf-8")
    public Flux<String> chat(@RequestParam("memoryId") String memoryId,
                             @RequestParam("message") String message) {
        // 工具在 LangChain4j 的线程池线程中执行，不能依赖 ThreadLocal 里的 UserHolder。
        // 把当前登录用户 ID 拼进 memoryId，@ToolMemoryId 会在工具执行时注入该值。
        UserDTO user = UserHolder.getUser();
        if (user == null || user.getId() == null) {
            return Flux.just("请先登录");
        }
        String scopedMemoryId = user.getId() + ":" + memoryId;
        return consultantService.chat(scopedMemoryId, message);
    }

}
