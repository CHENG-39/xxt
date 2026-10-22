<p align="center">
  <a href="https://www.springing.top" target="blank">
    <img src="images/logo.png" alt="Logo" width="156" height="156">
  </a>
  <h2 align="center" style="font-weight: 600">Spring-Superstar</h2>
  <p align="center">
    学习通在线刷课脚本 超星 学习通 云端刷课
  </p>
</p>

本项目宗旨是帮助大学生们解放双手，根据教程操作后就可以完成刷课，简单易懂，仅需手机就可以使用

>如果本项目对希望各位同学们给本仓库点一个免费的Star或者给小春子点一个Follow 谢谢大家！

![截图](/images/star.png)

## 用前必读必读！
默认fork仓库之后是公开的状态，也就是说你的账号和密码是处于一个明文状态！！很危险！！建议把仓库权限改为私有

之前本仓库就因为明文账号密码泄露导致一些同学账号被盗拿来恶作剧(不得不说世界上还是坏人多)，故提前在此说明，希望大家周知

## 快速开始

<a href="https://blog.springing.top/p/20241119/" target="blank">点击我查看操作说明</a>

<a href="https://github.com/Samueli924/chaoxing" target="blank">灵感来源</a>

## 多课程列表（多工作流）

一个课程列表 = 一条独立工作流，多条工作流会**并行**执行，效果等同于同时启动多个刷课进程。

配置文件支持三种写法（可混用）：

```ini
[common]
; 1) 旧写法，等于工作流 1
course_list = 111,222
; 2) 每个键一条工作流
course_list_2 = 333
course_list_3 = 444,555
; 3) | 分隔工作流，逗号分隔组内课程
course_lists = 666,777 | 888
```

命令行（`-l` 可重复，也支持 `|` 分组）：

```bash
python main.py -l 111,222 -l 333 -l 444,555   # 3 条工作流并行
python main.py -l "111,222|333"               # 1 个参数拆成 2 条工作流
```

并发控制：

```ini
jobs = 4              ; 每条工作流各自的章节并发
total_jobs_limit = 8  ; 所有工作流的总章节并发上限，0 表示不限制
```

也可以从命令行指定：`python main.py -l 111 -l 222 -j 2 --total-jobs-limit 4`。

- 3 条工作流 + `jobs=4` = 12 个章节并发，网络与风控压力较大，建议用 `total_jobs_limit` 收敛到 8~12。
- `total_jobs_limit` 小于工作流数量时，为保证每条工作流都能启动，实际按"每流 1 个章节并发"执行（总并发 = 工作流数量）。
- 每条工作流有独立的超星实例（独立限速器/回滚状态），但共享已登录会话、题库实例与 `cache.json`（同一道题只查一次）。
- 同一条课程 ID 出现在多条工作流时默认只归第一条，`allow_duplicate_course = true` 可放开。

只看配置解析结果，不登录也不学习：

```bash
python main.py --dry-run -l 111 -l 222 -l 333
```

## 赞助
>如果觉着代码对你有帮助，可以赞赏一下开发者

![截图](/images/reward.jpg)
