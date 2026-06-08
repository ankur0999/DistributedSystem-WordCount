package com.protozoa.rmi;

import java.io.Serializable;

public class RegisterReply implements Serializable {

    private static final long serialVersionUID = 1L;

    private String workerId;
    private boolean success;
    private String message;

    public RegisterReply() {
    }

    public RegisterReply(String workerId, boolean success, String message) {
        this.workerId = workerId;
        this.success = success;
        this.message = message;
    }

    public String getWorkerId() {
        return workerId;
    }

    public void setWorkerId(String workerId) {
        this.workerId = workerId;
    }

    public boolean isSuccess() {
        return success;
    }

    public void setSuccess(boolean success) {
        this.success = success;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }
}
