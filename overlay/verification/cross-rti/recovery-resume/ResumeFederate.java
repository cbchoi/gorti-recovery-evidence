package org.gorti.rti;

import com.google.gson.Gson;
import hla.rti1516e.*;
import hla.rti1516e.exceptions.FederateNameAlreadyInUse;
import hla.rti1516e.time.*;
import java.io.*;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.*;
import java.util.function.BooleanSupplier;

/** One federate JVM. The control pipe carries commands and observations, never RTI data. */
public final class ResumeFederate extends NullFederateAmbassador {
    static final Gson JSON = new Gson();
    static final String LABEL = "step-2";
    final RTIambassador rti;
    final String role, fed;
    final Path checkpoint;
    final URL fom;
    final List<Map<String,Object>> data = new ArrayList<>();
    final List<Double> grants = new ArrayList<>();
    ObjectClassHandle item;
    AttributeHandle attr, hidden;
    InteractionClassHandle pulse, noise;
    ParameterHandle payload;
    ObjectInstanceHandle object;
    String objectName, saveLabel, restoreLabel, restoreName;
    FederateHandle restoredHandle;
    boolean regulated, saved, restored, begun;
    boolean constrained;
    double logical;
    int state;

    ResumeFederate(String[] args) throws Exception {
        role=args[0]; fed=args[1]; checkpoint=Path.of(args[2],LABEL+"-"+role+".json");
        fom=Path.of(args[3]).toUri().toURL();
        rti=TestRti.ambassador(); TestRti.connect(rti,this);
    }
    void pump() throws Exception { rti.evokeMultipleCallbacks(0.001,0.01); }
    void until(BooleanSupplier pred,String what) throws Exception {
        long until=System.nanoTime()+15_000_000_000L;
        while(!pred.getAsBoolean() && System.nanoTime()<until) pump();
        if(!pred.getAsBoolean()) throw new IOException("Timed out: "+what);
    }
    HLAfloat64TimeFactory clock() throws Exception {return (HLAfloat64TimeFactory)rti.getTimeFactory();}
    static byte[] bytes(int v){return ByteBuffer.allocate(4).putInt(v).array();}
    static String hex(byte[] b){return java.util.Base64.getEncoder().encodeToString(b);}
    static double number(LogicalTime t){return ((HLAfloat64Time)t).getValue();}
    void identify() throws Exception {
        item=rti.getObjectClassHandle("HLAobjectRoot.Item");
        attr=rti.getAttributeHandle(item,"value"); hidden=rti.getAttributeHandle(item,"hidden");
        pulse=rti.getInteractionClassHandle("HLAinteractionRoot.Pulse");
        noise=rti.getInteractionClassHandle("HLAinteractionRoot.Noise");
        payload=rti.getParameterHandle(pulse,"payload");
    }
    void discovery(ObjectInstanceHandle h,ObjectClassHandle cls,String name){
        if(!cls.equals(item))throw new AssertionError("unexpected class");
        object=h;objectName=name;
    }
    public void discoverObjectInstance(ObjectInstanceHandle h,ObjectClassHandle cls,String name){discovery(h,cls,name);}
    public void discoverObjectInstance(ObjectInstanceHandle h,ObjectClassHandle cls,String name,FederateHandle producer){discovery(h,cls,name);}
    public void timeRegulationEnabled(LogicalTime t){regulated=true;logical=number(t);}
    @Override public void timeConstrainedEnabled(LogicalTime t){constrained=true;logical=number(t);}
    public void timeAdvanceGrant(LogicalTime t){logical=number(t);grants.add(logical);}
    public void initiateFederateSave(String l){saveLabel=l;}
    public void federationSaved(){saved=true;}
    public void federationNotSaved(SaveFailureReason r){throw new AssertionError("not saved "+r);}
    public void federationRestoreBegun(){begun=true;}
    public void initiateFederateRestore(String l,String n,FederateHandle h){restoreLabel=l;restoreName=n;restoredHandle=h;}
    public void federationRestored(){restored=true;}
    public void federationNotRestored(RestoreFailureReason r){throw new AssertionError("not restored "+r);}
    public void requestFederationRestoreFailed(String l){throw new AssertionError("restore request rejected "+l);}
    public void connectionLost(String s){throw new AssertionError("connection lost: "+s);}
    void record(String kind,byte[] v,byte[] tag,OrderType order){
        if(!role.equals("B") || order!=OrderType.RECEIVE || v==null || v.length!=4)throw new AssertionError("unexpected "+kind);
        int val=ByteBuffer.wrap(v).getInt();state=Math.floorMod(state+val,1000003);
        data.add(Map.of("kind",kind,"value",val,"tag",hex(tag),"order",order.toString(),"at_grant",logical));
    }
    @Override public void reflectAttributeValues(ObjectInstanceHandle h,AttributeHandleValueMap m,byte[] tag,OrderType o,TransportationTypeHandle tr,SupplementalReflectInfo info){
        if(!h.equals(object)||m.size()!=1||!m.containsKey(attr))throw new AssertionError("unexpected object or attribute set");
        record("attribute",m.get(attr),tag,o);
    }
    @Override public void receiveInteraction(InteractionClassHandle h,ParameterHandleValueMap m,byte[] tag,OrderType o,TransportationTypeHandle tr,SupplementalReceiveInfo info){
        if(!h.equals(pulse)||m.size()!=1||!m.containsKey(payload))throw new AssertionError("unsubscribed interaction or wrong parameters");
        record("interaction",m.get(payload),tag,o);
    }
    @Override public void receiveInteraction(InteractionClassHandle h,ParameterHandleValueMap m,byte[] tag,OrderType sent,TransportationTypeHandle tr,LogicalTime ts,OrderType received,MessageRetractionHandle rh,SupplementalReceiveInfo info){
        if(!role.equals("B")||!pulse.equals(h)||m.size()!=1||!m.containsKey(payload)||m.get(payload).length!=4
                ||sent!=OrderType.TIMESTAMP||received!=OrderType.TIMESTAMP||rh==null)throw new AssertionError("bad TSO metadata");
        int v=ByteBuffer.wrap(m.get(payload)).getInt();
        state=Math.floorMod(state+v,1000003);
        data.add(Map.of("value",v,"tag",hex(tag),"timestamp",number(ts),"prior_grant",logical));
    }
    Object cmd(String[] a) throws Exception {
        switch(a[0]){
        case "CREATE":rti.createFederationExecution(fed,new URL[]{fom},"HLAfloat64Time");break;
        case "JOIN":{
            long end=System.nanoTime()+25_000_000_000L;
            for(;;)try{rti.joinFederationExecution(role,"type-"+role,fed);break;}
                catch(FederateNameAlreadyInUse busy){if(System.nanoTime()>end)throw busy;Thread.sleep(150);}
            identify();return Map.of("name",role,"pid",ProcessHandle.current().pid());
        }
        case "DECLARE":{
            AttributeHandleSet set=rti.getAttributeHandleSetFactory().create();set.add(attr);
            if(role.equals("A")){set.add(hidden);rti.publishObjectClassAttributes(item,set);rti.publishInteractionClass(pulse);rti.publishInteractionClass(noise);}
            else {rti.subscribeObjectClassAttributes(item,set);rti.subscribeInteractionClass(pulse);}
            break;
        }
        case "OBJECT":object=rti.registerObjectInstance(item);objectName=rti.getObjectInstanceName(object);break;
        case "DISCOVER":until(()->object!=null,"discovery");break;
        case "REGULATE":rti.enableTimeRegulation(clock().makeInterval(.5));until(()->regulated,"regulation");break;
        case "CONSTRAIN":rti.enableTimeConstrained();until(()->constrained,"time constrained");return logical;
        case "TIMED":{
            int v=Integer.parseInt(a[1]);
            ParameterHandleValueMap pm=rti.getParameterHandleValueMapFactory().create(1);pm.put(payload,bytes(v));
            return rti.sendInteraction(pulse,pm,bytes(4000+v),clock().makeTime(7)).retractionHandleIsValid;
        }
        case "ADV":{
            HLAfloat64Time t=clock().makeTime(Double.parseDouble(a[2]));
            if(a[1].equals("TAR"))rti.timeAdvanceRequest(t);else if(a[1].equals("NMR"))rti.nextMessageRequest(t);else throw new IllegalArgumentException();
            break;
        }
        case "GRANT":until(()->!grants.isEmpty(),"time grant"); if(grants.size()!=1)throw new AssertionError(grants);
            double grant=grants.remove(0); if(number(rti.queryLogicalTime())!=grant)throw new AssertionError("clock differs from grant");return grant;
        case "SEND":{
            int input=Integer.parseInt(a[1]), seq=Integer.parseInt(a[2]);state=(state*17+input)%1000003;
            AttributeHandleValueMap av=rti.getAttributeHandleValueMapFactory().create(2);
            av.put(attr,bytes(state));av.put(hidden,bytes(-state-1));rti.updateAttributeValues(object,av,bytes(1000+seq));
            ParameterHandleValueMap pm=rti.getParameterHandleValueMapFactory().create(1);pm.put(payload,bytes(state+7));
            rti.sendInteraction(pulse,pm,bytes(2000+seq));
            rti.sendInteraction(noise,rti.getParameterHandleValueMapFactory().create(0),bytes(3000+seq));return state;
        }
        case "RECEIVE":until(()->data.size()>=2,"two data callbacks");break;
        case "READ":pump();List<Map<String,Object>> got=new ArrayList<>(data);data.clear();return Map.of("events",got,"state",state);
        case "SAVE":rti.requestFederationSave(LABEL);break;
        case "SAVE_PART":
            until(()->LABEL.equals(saveLabel),"initiate save");rti.federateSaveBegun();
            Files.writeString(checkpoint,JSON.toJson(Map.of("state",state,"object",objectName,"role",role,"label",LABEL)));
            rti.federateSaveComplete();break;
        case "SAVED":until(()->saved,"saved");break;
        case "RESTORE":rti.requestFederationRestore(LABEL);break;
        case "RESTORE_PART":{
            until(()->begun && LABEL.equals(restoreLabel),"initiate restore");
            if(!role.equals(restoreName))throw new AssertionError(restoreName);
            @SuppressWarnings("unchecked") Map<String,Object> cp=JSON.fromJson(Files.readString(checkpoint),Map.class);
            if(!role.equals(cp.get("role"))||!LABEL.equals(cp.get("label")))throw new AssertionError("wrong application checkpoint");
            state=((Number)cp.get("state")).intValue();objectName=(String)cp.get("object");
            rti.federateRestoreComplete();break;
        }
        case "RESTORED":
            until(()->restored,"restored");logical=number(rti.queryLogicalTime());
            if(!restoredHandle.equals(rti.getFederateHandle(role)))throw new AssertionError("restored identity");
            object=rti.getObjectInstanceHandle(objectName);
            return Map.of("time",logical,"state",state,"lookahead",((HLAfloat64Interval)rti.queryLookahead()).getValue());
        case "RESIGN":rti.resignFederationExecution(ResignAction.CANCEL_THEN_DELETE_THEN_DIVEST);break;
        case "DESTROY":rti.destroyFederationExecution(fed);break;
        case "CLOSE":rti.disconnect();break;
        default:throw new IllegalArgumentException(a[0]);
        }
        return true;
    }
    public static void main(String[] args) throws Exception {
        ResumeFederate p=new ResumeFederate(args);
        BufferedReader input=new BufferedReader(new InputStreamReader(System.in));
        System.out.println("@READY");String line;
        while((line=input.readLine())!=null){
            try{Object v=p.cmd(line.split(" "));System.out.println("@OK "+JSON.toJson(v));}
            catch(Throwable t){t.printStackTrace(System.err);System.out.println("@ERROR "+t);System.exit(2);}
            if(line.equals("CLOSE"))break;
        }
    }
}
