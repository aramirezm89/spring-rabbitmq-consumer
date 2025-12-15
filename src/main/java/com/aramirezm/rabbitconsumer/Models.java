package com.aramirezm.rabbitconsumer;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

public class Models {

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class Shape{
        private String messageId;
        private String name;
        private Integer numberOfSides;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class Color{
        private String messageId;
        private String name;
        private String hexValue;
    }
}
