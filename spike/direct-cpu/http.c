#define _GNU_SOURCE
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netinet/tcp.h>
#include <assert.h>
#include <stdlib.h>
#include <unistd.h>
#include <stdio.h>
#include <pthread.h>
#include <string.h>
#include <time.h>
int port,n,rep,workers,size,mode;
double ts[100000];
pthread_barrier_t gate;
double now(){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec+t.tv_nsec*1e-9;}
void *drive(void *v){
 int fd=socket(AF_INET,SOCK_STREAM,0), one=1;
 struct sockaddr_in addr={.sin_family=AF_INET,.sin_port=htons(port),.sin_addr.s_addr=htonl(INADDR_LOOPBACK)};
 assert(connect(fd,(void*)&addr,sizeof addr)==0);
 setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&one,sizeof one);
 char b[131073],query[512],msg[1024],index[64];
 sprintf(index,"src-%d",size);
 if(mode==3)strcpy(index,"pressure");
 pthread_barrier_wait(&gate);
 for(int i=(long)v;i<n;i+=workers){
 int k=i+rep*113;
 int len=sprintf(query,"{\"size\":%d,%s\"query\":{\"range\":{\"seq\":{\"gte\":%d}}}}",mode==2?0:16,mode==1?"\"_source\":false,":mode==2?"\"track_total_hits\":true,":"",mode==3?(k%128)*16:k*17%1008);
 int l=sprintf(msg,"POST /%s/_search?request_cache=false HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s",index,len,query);
 double t=now();
 assert(send(fd,msg,l,0)==l);
 int have=0;char *end;
 do{int r=recv(fd,b+have,131072-have,0);assert(r>0);have+=r;b[have]=0;}while(!(end=strstr(b,"\r\n\r\n")));
 assert(!strncmp(b,"HTTP/1.1 200",12));
 char *cl=strcasestr(b,"content-length:");assert(cl&&cl<end);
 int body=atoi(cl+15);assert(body>=(mode==0||mode==3?size*16:80));
 int remain=body-(have-(end+4-b));
 while(remain>0){int r=recv(fd,b,131072,0);assert(r>0);remain-=r;}
 assert(remain==0);
 ts[i]=(now()-t)*1000;
 }
 close(fd);return NULL;
}
int cmp(const void *a,const void*b){double d=*(double*)a-*(double*)b;return (d>0)-(d<0);}
int main(int argc,char **argv){
 if(argc!=7)return 2;
 port=atoi(argv[1]);n=atoi(argv[2]);rep=atoi(argv[3]);workers=atoi(argv[4]);size=atoi(argv[5]);mode=atoi(argv[6]);
 pthread_t threads[64];assert(n>0&&n<=100000&&workers>0&&workers<=64&&rep>=0&&rep<10000&&(size==65536||size==1024));
 pthread_barrier_init(&gate,NULL,workers+1);
 for(long i=0;i<workers;i++)assert(!pthread_create(&threads[i],0,drive,(void*)i));
 double t=now();pthread_barrier_wait(&gate);
 for(int i=0;i<workers;i++)pthread_join(threads[i],0);
 double sec=now()-t;qsort(ts,n,sizeof(double),cmp);
 printf("%f %f\n",n/sec,ts[n*95/100]);
}
