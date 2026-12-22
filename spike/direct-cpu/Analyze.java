import java.nio.file.*;
import java.util.*;
import jdk.jfr.consumer.*;
class Analyze {
 static void add(Map<String,Long> m,String s,long n){m.merge(s,n,Long::sum);}
 public static void main(String[] args)throws Exception{
 for(String file:args){
 var top=new HashMap<String,Long>();var inc=new HashMap<String,Long>();var tid=new HashMap<String,Long>();
 try(var r=new RecordingFile(Path.of(file))){
 while(r.hasMoreEvents()){
 var e=r.readEvent();
 if(!e.getEventType().getName().equals("jdk.CPUTimeSample"))continue;
 if(e.getStackTrace()==null){add(top,"no stack",1);continue;}
 var frames=e.getStackTrace().getFrames();
 Set<String> seen=new HashSet<>();
 for(var f:frames){
 var m=f.getMethod();if(m==null)continue;
 var name=m.getType().getName().replaceAll(".*\\.","")+"."+m.getName();
 if(seen.isEmpty())add(top,name,1);
 if(seen.add(name))add(inc,name,1);
 }
 var thread=e.getThread("eventThread");if(thread!=null)add(tid,thread.getJavaName().replaceAll("\\d+",""),1);
 }}
 System.out.println(file);
 for(var map:List.of(top,tid,inc)){
 System.out.println(map==top?"TOP":map==tid?"THREAD":"INCLUSIVE");
 map.entrySet().stream().sorted(Map.Entry.<String,Long>comparingByValue().reversed()).limit(map==inc?140:24).forEach(x->System.out.println(x.getValue()+" "+x.getKey()));}
 }}
}
