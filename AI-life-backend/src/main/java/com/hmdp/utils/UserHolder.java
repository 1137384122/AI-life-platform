package com.hmdp.utils;

import com.hmdp.dto.UserDTO;

public class UserHolder {

    // 请求线程内保存当前登录用户；不要用 InheritableThreadLocal，线程池复用时会串用户。
    private static final ThreadLocal<UserDTO> tl = new ThreadLocal<>();

    public static void saveUser(UserDTO user){
        tl.set(user);
    }

    public static UserDTO getUser(){
        return tl.get();
    }

    public static void removeUser(){
        tl.remove();
    }
}
