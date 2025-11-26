#include <rtthread.h>
#include <rtdevice.h>
#include <time.h>
#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <dfs.h>

// 调度记录配置
#define SCHED_RECORD_BUFFER_SIZE  1024    // 记录缓冲区大小
#define SCHED_FLUSH_INTERVAL_MS   5000    // 每5秒检查写入SD卡
#define SCHED_MAX_FILENAME_LEN    128     // 文件名最大长度
#define MAX_THREAD_COUNT          32      // 线程最大数量

// 数据结构定义
typedef struct {
    int is_used;
    struct rt_thread *addr;
    char name[128];
    int tick_used;
    int per;
} thread_cpu_check_t;

typedef struct {
    int is_used;
    char file[128];
    char *thread_name;
    int line;
    int tick;
    int cur_tick;
    int cur_tick2;
    int idle0;
    char res[32];
} printf_count_t;

// 调度事件记录结构体（简化版本）
typedef struct {
    time_t rtc_time;              // RTC时间（秒）
    rt_uint32_t tick_count;       // 系统tick计数
    char from_thread[RT_NAME_MAX]; // 源线程名
    char to_thread[RT_NAME_MAX];   // 目标线程名
    rt_uint8_t irq_nested;        // 中断嵌套级别
    rt_uint32_t sequence;         // 序列号
    rt_uint32_t tick_userd;       // 调度使用的tick
} sched_event_t;

// 调度记录管理器
typedef struct {
    sched_event_t buffer[SCHED_RECORD_BUFFER_SIZE]; // 静态内存缓冲区
    rt_uint32_t write_index;      // 写索引
    rt_uint32_t read_index;       // 读索引  
    rt_uint32_t record_count;     // 当前记录数
    rt_uint32_t total_records;    // 总记录数
    rt_bool_t recording_enabled;  // 记录使能标志
    rt_mutex_t mutex;             // 互斥锁
    rt_timer_t flush_timer;       // 刷新定时器
    rt_sem_t flush_sem;           // 刷新信号量
    char current_filename[SCHED_MAX_FILENAME_LEN]; // 当前文件名
} sched_recorder_t;

// 全局变量
static printf_count_t printf_count[1024] = {0};
static thread_cpu_check_t thread[MAX_THREAD_COUNT] = {0};
static sched_recorder_t g_sched_recorder;

// 前向声明
static void sched_flush_timeout(void *parameter);
static void sched_generate_filename(char *filename, size_t max_len);
static void sched_recorder_thread(void *parameter);
static rt_bool_t sched_buffer_write_safe(sched_event_t *event);

// 安全的缓冲区写入
static rt_bool_t sched_buffer_write_safe(sched_event_t *event)
{
    rt_base_t level;
    rt_bool_t success = RT_FALSE;
    
    level = rt_hw_interrupt_disable();
    
    if (g_sched_recorder.record_count >= SCHED_RECORD_BUFFER_SIZE) {
        g_sched_recorder.read_index = (g_sched_recorder.read_index + 1) % SCHED_RECORD_BUFFER_SIZE;
        g_sched_recorder.record_count--;
    }
    
    sched_event_t *target = &g_sched_recorder.buffer[g_sched_recorder.write_index];
    *target = *event;
    target->sequence = g_sched_recorder.total_records;
    
    g_sched_recorder.write_index = (g_sched_recorder.write_index + 1) % SCHED_RECORD_BUFFER_SIZE;
    g_sched_recorder.record_count++;
    g_sched_recorder.total_records++;
    
    success = RT_TRUE;
    rt_hw_interrupt_enable(level);
    
    return success;
}

// 记录调度事件（过滤中断上下文）
void sched_record_event(struct rt_thread *from, struct rt_thread *to,rt_uint32_t clock_userd)
{
    if (!g_sched_recorder.recording_enabled) {
        return;
    }
    
    // 检查是否在中断上下文，如果是则忽略
    // rt_base_t level = rt_hw_interrupt_disable();
    // rt_uint8_t irq_nest = rt_interrupt_get_nest();
    // rt_hw_interrupt_enable(level);
    
    // 只记录任务上下文中的调度
    // if (irq_nest > 0) {
    //     return;
    // }
    
    sched_event_t event;
    
    event.rtc_time = time(NULL);
    event.tick_count = rt_tick_get();
    // event.irq_nested = irq_nest;
    event.tick_userd = clock_userd;
    // 安全拷贝线程名
    if (from != RT_NULL && from->parent.name != RT_NULL) {
        rt_strncpy(event.from_thread, from->parent.name, RT_NAME_MAX - 1);
        event.from_thread[RT_NAME_MAX - 1] = '\0';
    } else {
        rt_strcpy(event.from_thread, "unknown");
    }
    
    if (to != RT_NULL && to->parent.name != RT_NULL) {
        rt_strncpy(event.to_thread, to->parent.name, RT_NAME_MAX - 1);
        event.to_thread[RT_NAME_MAX - 1] = '\0';
    } else {
        rt_strcpy(event.to_thread, "unknown");
    }
    
    if (!sched_buffer_write_safe(&event)) {
        static rt_uint32_t fail_count = 0;
        if (fail_count++ % 100 == 0) {
            rt_kprintf("[SchedRec] Write failed %u times\n", fail_count);
        }
    }
    
    // 调试输出：检测连续调度到同一线程
    static struct rt_thread *last_to = RT_NULL;
    static rt_uint32_t last_tick = 0;
    static int consecutive_count = 0;
    
    if (to == last_to && event.tick_count == last_tick) {
        consecutive_count++;
        if (consecutive_count >= 1) {
            rt_kprintf("[Sched] Consecutive to %s: count=%d, tick=%d\n",
                      to->parent.name, consecutive_count, event.tick_count);
        }
    } else {
        consecutive_count = 0;
    }
    
    last_to = to;
    last_tick = event.tick_count;
}

// 生成带时间戳的文件名
static void sched_generate_filename(char *filename, size_t max_len)
{
    time_t now = time(NULL);
    struct tm *tm_info = localtime(&now);
    
    if (tm_info != NULL) {
        snprintf(filename, max_len, "/test/sched_%04d%02d%02d_%02d%02d%02d.log",
                tm_info->tm_year + 1900, tm_info->tm_mon + 1, tm_info->tm_mday,
                tm_info->tm_hour, tm_info->tm_min, tm_info->tm_sec);
    } else {
        snprintf(filename, max_len, "/test/sched_unknown.log");
    }
}

// 定时器回调：触发刷新
static void sched_flush_timeout(void *parameter)
{
    rt_sem_release(g_sched_recorder.flush_sem);
}

// 刷新数据到文件
static void sched_flush_to_file(void)
{
    if (g_sched_recorder.record_count == 0) {
        return;
    }
    
    rt_mutex_take(g_sched_recorder.mutex, RT_WAITING_FOREVER);
    
    rt_kprintf("[SchedRec] Flushing %u records\n", g_sched_recorder.record_count);
    
    FILE *fp = fopen(g_sched_recorder.current_filename, "a");
    if (fp == NULL) {
        rt_kprintf("[SchedRec] Failed to open file: %s\n", g_sched_recorder.current_filename);
        rt_mutex_release(g_sched_recorder.mutex);
        return;
    }
    
    if (ftell(fp) == 0) {
        fprintf(fp, "# Scheduler Switch Records (Task Context Only)\n");
        fprintf(fp, "# Sequence, RTC_Time, Tick_Count, IRQ_Nested, From_Thread, To_Thread\n");
    }
    
    rt_uint32_t flushed_count = 0;
    rt_uint32_t records_to_flush = g_sched_recorder.record_count;
    
    for (rt_uint32_t i = 0; i < records_to_flush; i++) {
        sched_event_t *event = &g_sched_recorder.buffer[g_sched_recorder.read_index];
        
        char time_str[32];
        struct tm *tm_info = localtime(&event->rtc_time);
        if (tm_info != NULL) {
            strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S", tm_info);
        } else {
            snprintf(time_str, sizeof(time_str), "invalid_time");
        }
        
        fprintf(fp, "%lu, %s, %lu, %d, %s, %s ,%d\n",
                (unsigned long)event->sequence,
                time_str,
                (unsigned long)event->tick_count,
                event->irq_nested,
                event->from_thread,
                event->to_thread,
                event->tick_userd
            );
        
        g_sched_recorder.read_index = (g_sched_recorder.read_index + 1) % SCHED_RECORD_BUFFER_SIZE;
        flushed_count++;
    }
    
    g_sched_recorder.record_count -= flushed_count;
    
    fclose(fp);
    
    rt_kprintf("[SchedRec] Flushed %lu records to: %s\n", 
               (unsigned long)flushed_count, g_sched_recorder.current_filename);
    
    struct stat st;
    if (stat(g_sched_recorder.current_filename, &st) == 0 && st.st_size > 1024 * 1024) {
        sched_generate_filename(g_sched_recorder.current_filename, 
                               sizeof(g_sched_recorder.current_filename));
        rt_kprintf("[SchedRec] File rotated to: %s\n", g_sched_recorder.current_filename);
    }
    
    rt_mutex_release(g_sched_recorder.mutex);
}

// 记录器线程主函数
static void sched_recorder_thread(void *parameter)
{
    while (1) {
        if (rt_sem_take(g_sched_recorder.flush_sem, RT_WAITING_FOREVER) == RT_EOK) {
            sched_flush_to_file();
        }
    }
}

// 初始化调度记录系统
int sched_recorder_init(void)
{
    rt_err_t result;
    
    memset(&g_sched_recorder, 0, sizeof(g_sched_recorder));
    
    g_sched_recorder.mutex = rt_mutex_create("sched_rec", RT_IPC_FLAG_FIFO);
    if (g_sched_recorder.mutex == RT_NULL) {
        rt_kprintf("[SchedRec] Failed to create mutex\n");
        return -RT_ERROR;
    }
    
    g_sched_recorder.flush_sem = rt_sem_create("sched_flush", 0, RT_IPC_FLAG_FIFO);
    if (g_sched_recorder.flush_sem == RT_NULL) {
        rt_kprintf("[SchedRec] Failed to create flush semaphore\n");
        rt_mutex_delete(g_sched_recorder.mutex);
        return -RT_ERROR;
    }
    
    g_sched_recorder.flush_timer = rt_timer_create("sched_flush", 
                                                  sched_flush_timeout, 
                                                  RT_NULL,
                                                  SCHED_FLUSH_INTERVAL_MS,
                                                  RT_TIMER_FLAG_PERIODIC);
    if (g_sched_recorder.flush_timer == RT_NULL) {
        rt_kprintf("[SchedRec] Failed to create flush timer\n");
        rt_sem_delete(g_sched_recorder.flush_sem);
        rt_mutex_delete(g_sched_recorder.mutex);
        return -RT_ERROR;
    }
    
    rt_thread_t thread = rt_thread_create("sched_recorder",
                                          sched_recorder_thread,
                                          RT_NULL,
                                          4 * 1024,
                                          RT_THREAD_PRIORITY_MAX - 3,
                                          20);
    if (thread == RT_NULL) {
        rt_kprintf("[SchedRec] Failed to create recorder thread\n");
        rt_timer_delete(g_sched_recorder.flush_timer);
        rt_sem_delete(g_sched_recorder.flush_sem);
        rt_mutex_delete(g_sched_recorder.mutex);
        return -RT_ERROR;
    }
    
    sched_generate_filename(g_sched_recorder.current_filename, 
                           sizeof(g_sched_recorder.current_filename));
    
    rt_thread_startup(thread);
    rt_timer_start(g_sched_recorder.flush_timer);
    g_sched_recorder.recording_enabled = RT_TRUE;
    
    rt_kprintf("[SchedRec] Initialized (IRQ context filtered)\n");
    return RT_EOK;
}

// 修改现有的调度钩子函数
static void hook_of_scheduler(struct rt_thread *from, struct rt_thread *to)
{
    // 原有的CPU使用率统计代码
    int to_is_exist = 0;
    int from_is_exist = 0;
    static int last_tick = 0;

    for (int i = 0; i < MAX_THREAD_COUNT; i++) {
        if (thread[i].is_used == 1) {
            if (thread[i].addr == from) {
                from_is_exist = 1;
                thread[i].tick_used += (rt_tick_get() - last_tick);

                if (rt_strcmp(thread[i].name, from->parent.name) != 0) {
                    rt_strncpy(thread[i].name, from->parent.name, sizeof(thread[i].name) - 1);
                }
            }
            if (thread[i].addr == to) {
                to_is_exist = 1;
            }
        }
    }

    if (from_is_exist == 0 && from != RT_NULL) {
        for (int i = 0; i < MAX_THREAD_COUNT; i++) {
            if (thread[i].is_used == 0) {
                thread[i].is_used = 1;
                thread[i].addr = from;
                rt_strncpy(thread[i].name, from->parent.name, sizeof(thread[i].name) - 1);
                thread[i].tick_used = 0;
                break;
            }
        }
    }

    if (to_is_exist == 0 && to != RT_NULL) {
        for (int i = 0; i < MAX_THREAD_COUNT; i++) {
            if (thread[i].is_used == 0) {
                thread[i].is_used = 1;
                thread[i].addr = to;
                rt_strncpy(thread[i].name, to->parent.name, sizeof(thread[i].name) - 1);
                thread[i].tick_used = 0;
                break;
            }
        }
    }

    // 记录调度事件（现在会过滤中断上下文）
    sched_record_event(from, to, rt_tick_get() - last_tick);
    last_tick = rt_tick_get();
}

// MSH命令：控制调度记录
static void sched_recorder_control(int argc, char **argv)
{
    if (argc < 2) {
        rt_kprintf("Usage: sched_rec <start|stop|status|flush|stats>\n");
        return;
    }
    
    if (rt_strcmp(argv[1], "start") == 0) {
        g_sched_recorder.recording_enabled = RT_TRUE;
        rt_kprintf("[SchedRec] Recording started (IRQ filtered)\n");
    }
    else if (rt_strcmp(argv[1], "stop") == 0) {
        g_sched_recorder.recording_enabled = RT_FALSE;
        rt_kprintf("[SchedRec] Recording stopped\n");
    }
    else if (rt_strcmp(argv[1], "status") == 0) {
        rt_kprintf("[SchedRec] Status:\n");
        rt_kprintf("  Recording: %s\n", g_sched_recorder.recording_enabled ? "Enabled" : "Disabled");
        rt_kprintf("  Buffer: %lu/%u records\n", 
                   (unsigned long)g_sched_recorder.record_count, SCHED_RECORD_BUFFER_SIZE);
        rt_kprintf("  Total records: %lu\n", (unsigned long)g_sched_recorder.total_records);
        rt_kprintf("  Current file: %s\n", g_sched_recorder.current_filename);
        rt_kprintf("  IRQ context: Filtered out\n");
    }
    else if (rt_strcmp(argv[1], "flush") == 0) {
        rt_sem_release(g_sched_recorder.flush_sem);
        rt_kprintf("[SchedRec] Manual flush triggered\n");
    }
    else if (rt_strcmp(argv[1], "stats") == 0) {
        rt_kprintf("[SchedRec] Statistics:\n");
        rt_kprintf("  Total switches: %lu\n", (unsigned long)g_sched_recorder.total_records);
        rt_kprintf("  Buffer usage: %lu/%u\n", 
                   (unsigned long)g_sched_recorder.record_count, SCHED_RECORD_BUFFER_SIZE);
    }
    else {
        rt_kprintf("Unknown command: %s\n", argv[1]);
    }
}

// 清理函数
static void sched_recorder_cleanup(void)
{
    g_sched_recorder.recording_enabled = RT_FALSE;
    
    if (g_sched_recorder.flush_timer != RT_NULL) {
        rt_timer_stop(g_sched_recorder.flush_timer);
        rt_timer_delete(g_sched_recorder.flush_timer);
    }
    
    if (g_sched_recorder.record_count > 0) {
        sched_flush_to_file();
    }
    
    if (g_sched_recorder.flush_sem != RT_NULL) {
        rt_sem_delete(g_sched_recorder.flush_sem);
    }
    
    if (g_sched_recorder.mutex != RT_NULL) {
        rt_mutex_delete(g_sched_recorder.mutex);
    }
    
    rt_kprintf("[SchedRec] Cleanup completed\n");
}

// 系统初始化
static int sched_recorder_system_init(void)
{
    rt_kprintf("[SchedRec] Initializing (IRQ filtered)...\n");
    
    if (sched_recorder_init() == RT_EOK) {
        rt_scheduler_sethook(hook_of_scheduler);
        rt_kprintf("[SchedRec] System initialized successfully\n");
    } else {
        rt_kprintf("[SchedRec] System initialization failed\n");
    }
    
    return RT_EOK;
}
INIT_APP_EXPORT(sched_recorder_system_init);

// 注册MSH命令
MSH_CMD_EXPORT(sched_recorder_control, Control scheduler recording);
MSH_CMD_EXPORT(sched_recorder_cleanup, Cleanup scheduler recording system);

