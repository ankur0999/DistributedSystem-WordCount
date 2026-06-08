package com.protozoa.rmi;

import com.protozoa.ReportArgs;
import com.protozoa.ReportReply;
import com.protozoa.WorkReply;

import java.rmi.Remote;
import java.rmi.RemoteException;

public interface CoordinatorService extends Remote {

    RegisterReply registerWorker(String hostname) throws RemoteException;

    void heartbeat(String workerId) throws RemoteException;

    void unregisterWorker(String workerId) throws RemoteException;

    WorkReply requestWork(String workerId) throws RemoteException;

    ReportReply reportComplete(String workerId, ReportArgs args) throws RemoteException;

    void submitJob(JobConfig config) throws RemoteException;

    boolean isJobDone() throws RemoteException;

    JobMetrics getMetrics() throws RemoteException;

    JobPhase getPhase() throws RemoteException;
}
